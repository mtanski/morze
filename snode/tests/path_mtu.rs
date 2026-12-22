//! The server binary binds for the path (REVIEW.md R1 step 4g):
//! discovery reports the path MTU in the ready line, and `--mtu`
//! overrides it -- the offer (and so the negotiated frame size)
//! follows the effective MTU. Both tests run the real binary on the
//! memory backend over loopback (discovered 65536), hermetic: no
//! filesystem, no store, no peer configured.

use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::rpc::dispatch::Event;
use shinkansen::transport::Budget;

/// Generous one-sided bounds: `snode --mem` binds in milliseconds;
/// they only fire when something is actually wrong (a wedged party
/// is killed and fails the test, never hangs the suite).
const READY_TIMEOUT: Duration = Duration::from_secs(30);
const TRAFFIC_TIMEOUT: Duration = Duration::from_secs(30);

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

fn spawn_snode(extra: &[&str]) -> (KillOnDrop, Receiver<String>) {
    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_snode"))
            .args(["--mem", "--port", "0"])
            .args(extra)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn snode"),
    );
    let stdout = child.0.stdout.take().expect("stdout piped");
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
    (child, rx)
}

fn recv_line(rx: &Receiver<String>, what: &str) -> String {
    match rx.recv_timeout(READY_TIMEOUT) {
        Ok(line) => line,
        Err(RecvTimeoutError::Timeout) => panic!("no {what} line within {READY_TIMEOUT:?}"),
        Err(RecvTimeoutError::Disconnected) => panic!("stdout closed before a {what} line"),
    }
}

/// Pull the ready line's flat-JSON `mtu` field (hand-parsed: the
/// ready line is one flat object of quoted strings and bare
/// numbers, no serde).
fn ready_mtu(ready: &str) -> u32 {
    let needle = "\"mtu\":";
    let at = ready
        .find(needle)
        .unwrap_or_else(|| panic!("ready line missing {needle}: {ready:?}"));
    let rest = &ready[at + needle.len()..];
    let end = rest
        .find([',', '}'])
        .unwrap_or_else(|| panic!("ready line field mtu unterminated: {ready:?}"));
    rest[..end]
        .parse()
        .unwrap_or_else(|_| panic!("ready line field mtu not an integer: {ready:?}"))
}

/// The real bind address from the ready line (`--port 0` binds
/// ephemeral; the ready line is the only port source).
fn ready_bind(ready: &str) -> SocketAddr {
    let bind = ready
        .split("\"bind\":\"")
        .nth(1)
        .unwrap_or_else(|| panic!("no bind field in ready line: {ready:?}"))
        .split('"')
        .next()
        .unwrap()
        .to_string();
    bind.parse()
        .unwrap_or_else(|_| panic!("ready line bind must parse: {bind:?}"))
}

/// The ready line reports the path MTU the server bound for:
/// loopback discovers 65536 (decision D1 -- discovery, not a
/// guess), and the field sits inside the unchanged one-ready-line
/// stdout contract.
#[test]
fn ready_line_reports_the_loopback_path_mtu() {
    let (_child, stdout) = spawn_snode(&[]);
    let ready = recv_line(&stdout, "ready");
    assert!(
        ready.starts_with("ready {\"bind\":\"127.0.0.1:"),
        "first stdout line is not the ready line: {ready:?}"
    );
    assert_eq!(
        ready_mtu(&ready),
        65536,
        "loopback discovery must report the loopback MTU: {ready:?}"
    );
    let addr = ready_bind(&ready);
    assert!(addr.port() > 0, "ready line must carry the real port");
}

/// `--mtu 9000` wins over loopback's discovered 65536: the server's
/// ready line reports the override, and a client offering the same
/// MTU negotiates the 9000-path frame size (8908 = 9000 - 28 bytes
/// of IP+UDP - 64 bytes of datagram/DATA/reply headers). One small
/// put round-trips so the handshake actually ran end to end.
#[test]
fn mtu_override_negotiates_the_frame_size() {
    let (_child, stdout) = spawn_snode(&["--mtu", "9000"]);
    let ready = recv_line(&stdout, "ready");
    assert_eq!(
        ready_mtu(&ready),
        9000,
        "the --mtu override must reach the ready line: {ready:?}"
    );
    let addr = ready_bind(&ready);

    // The client: one bearer, one session, offering the same MTU.
    // set_path_mtu BEFORE the first poll, so the HELLO carries the
    // derived (8908) offer; without it the client would offer the
    // loopback 64512 and the negotiated min would hide the server's
    // side of the agreement.
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse().unwrap(), 65536).unwrap();
    let mut client = Session::client(bearer, Budget::new(1024, 65536), addr);
    client.set_path_mtu(9000);

    let mut replies = std::collections::HashMap::new();
    let pump = |client: &mut Session<BatchIoUring>,
                    replies: &mut std::collections::HashMap<u64, Vec<u8>>| {
        for ev in client.poll(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64,
        ) {
            if let Event::Completed { request_id, reply } = ev {
                replies.insert(request_id, reply.body());
            }
        }
    };

    let id = [0xABu8; 16];
    let mut body = Vec::with_capacity(16 + 4096);
    body.extend_from_slice(&id);
    body.extend_from_slice(&[0x5A; 4096]);
    let deadline = Instant::now() + TRAFFIC_TIMEOUT;
    let rid = loop {
        match client.submit_small(0x10, 0, 0, &body, 30_000, now_ms(), false) {
            Ok(rid) => break rid,
            Err(SubmitError::Handshake) | Err(SubmitError::NoCredit) => {
                pump(&mut client, &mut replies);
                assert!(Instant::now() < deadline, "submit deadline");
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(e) => panic!("submit_small: {e:?}"),
        }
    };
    loop {
        if replies.contains_key(&rid) {
            break;
        }
        pump(&mut client, &mut replies);
        assert!(
            Instant::now() < deadline,
            "no reply for the put within {TRAFFIC_TIMEOUT:?}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    // The handshake ran and both offers derived from MTU 9000.
    assert_eq!(
        client.negotiated_frame_bytes(),
        Some(8908),
        "the negotiated frame must be the 9000-path frame size"
    );
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
