//! End-to-end process shutdown: the snode binary must answer
//! SIGTERM with a clean stop (durable store, exit 0, `stopped` on
//! stderr) once the orchestrator has seen the ready line on stdout.
//! `--mem` keeps it hermetic: no filesystem, no device, no peer
//! needed. The wait windows are generous and one-sided (a wedged
//! child is SIGKILLed and fails the test), so the test cannot hang
//! and has no timing assumptions between the parties.

use std::io::{BufRead, BufReader, Read};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

/// SIGTERM on Linux (x86-64/aarch64).
const SIGTERM: i32 = 15;
/// Generous bounds: snode --mem binds and prints `ready` in
/// milliseconds; these only fire when something is actually wrong.
const READY_TIMEOUT: Duration = Duration::from_secs(30);
const EXIT_TIMEOUT: Duration = Duration::from_secs(30);

fn send_signal(pid: u32, sig: i32) {
    // SAFETY: kill(2) takes plain ints, no pointers involved.
    unsafe {
        assert_eq!(kill(pid as i32, sig), 0, "kill({sig}) failed");
    }
}

fn kill_child(child: &mut Child) {
    // std's `Child::kill` is the SIGKILL fallback.
    let _ = child.kill();
    let _ = child.wait();
}

/// Spawn `snode --mem --port 0` with piped stdio.
fn spawn_snode() -> Child {
    Command::new(env!("CARGO_BIN_EXE_snode"))
        .args(["--mem", "--port", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn snode")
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

/// The graceful-shutdown stdout contract, second line: a flat JSON
/// object carrying every key of the fixed stats shape (values are
/// the caller's business; --mem reports zeros).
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
        "attached_refusals",
        "stalls",
        "uptime_ms",
    ] {
        let needle = format!("\"{key}\":");
        assert!(line.contains(&needle), "stats line missing {needle}: {line:?}");
    }
    // Both must be zero on any healthy run: a nonzero value is a
    // bug in the one-ring paths, not a condition to tolerate.
    for counter in ["attached_refusals", "stalls"] {
        let needle = format!("\"{counter}\":0");
        assert!(line.contains(&needle), "{counter} must be 0: {line:?}");
    }
}

/// Bounded wait for the child to exit; SIGKILL + panic past the
/// deadline (never hang the suite).
fn wait_exit(child: &mut Child, why: &str) -> Option<i32> {
    let deadline = Instant::now() + EXIT_TIMEOUT;
    loop {
        match child.try_wait().expect("try_wait") {
            Some(status) => break status.code(),
            None if Instant::now() >= deadline => {
                kill_child(child);
                panic!("snode did not exit within {EXIT_TIMEOUT:?} of {why}");
            }
            None => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

#[test]
fn sigterm_shuts_down_gracefully() {
    let mut child = spawn_snode();
    let pid = child.id();
    let stdout = spawn_stdout_reader(&mut child);

    // The ready line: the only thing stdout may ever carry, with
    // the real (nonzero) bound port and this child's pid.
    let ready = recv_line(&stdout, "ready");
    assert!(
        ready.starts_with("ready {\"bind\":\"127.0.0.1:"),
        "first stdout line is not the ready line: {ready:?}"
    );
    assert!(ready.contains("\"backend\":\"mem\""), "{ready}");
    assert!(ready.contains("\"flush\":\"mem\""), "{ready}");
    assert!(
        ready.contains(&format!("\"pid\":{pid}}}")),
        "ready line pid must be the child's pid ({pid}): {ready}"
    );
    let bind = ready
        .split("\"bind\":\"")
        .nth(1)
        .unwrap()
        .split('"')
        .next()
        .unwrap()
        .to_string();
    let port: u16 = bind
        .rsplit(':')
        .next()
        .unwrap()
        .parse()
        .expect("bind port must be numeric");
    assert!(port > 0, "bound port must be the real one, got {bind:?}");

    send_signal(pid, SIGTERM);
    let code = wait_exit(&mut child, "SIGTERM").expect("exit status must have a code");
    assert_eq!(code, 0, "graceful SIGTERM shutdown must exit 0");

    // Drain whatever stdout still holds: exactly ONE more line, the
    // shutdown stats line, after the ready line and before EOF
    // (stdout = ready + stats, in that order, nothing else).
    let stats = recv_line(&stdout, "stats");
    assert_stats_keys(&stats, "mem");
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

    // `stopped` on stderr, plus the human listening line that used
    // to go to stdout.
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .expect("stderr piped")
        .read_to_string(&mut stderr)
        .expect("read stderr");
    assert!(stderr.contains("stopped"), "stderr: {stderr:?}");
    assert!(
        stderr.contains("snode listening on port"),
        "human diagnostic must be on stderr: {stderr:?}"
    );
}

#[test]
fn sigint_shuts_down_gracefully() {
    let mut child = spawn_snode();
    let pid = child.id();
    let stdout = spawn_stdout_reader(&mut child);
    let ready = recv_line(&stdout, "ready");
    assert!(ready.starts_with("ready {"), "{ready:?}");

    const SIGINT: i32 = 2;
    send_signal(pid, SIGINT);
    let code = wait_exit(&mut child, "SIGINT").expect("exit status must have a code");
    assert_eq!(code, 0, "graceful SIGINT shutdown must exit 0");

    let mut stderr = String::new();
    child
        .stderr
        .take()
        .expect("stderr piped")
        .read_to_string(&mut stderr)
        .expect("read stderr");
    assert!(stderr.contains("stopped"), "stderr: {stderr:?}");

    // The graceful SIGINT path emits the stats line too (stdout's
    // second line, after the ready line).
    let stats = recv_line(&stdout, "stats");
    assert_stats_keys(&stats, "mem");
}
