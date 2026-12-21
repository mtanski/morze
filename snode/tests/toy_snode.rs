//! snode tests: put/get round trip and a chunk replay, in-process.
//!
//! The server is driven through the Engine reactor loop (same shape as
//! the example); the client session is driven by the test body.

use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shinkansen::bearer::BatchIoUring;
use shinkansen::client::{Session, SubmitError};
use shinkansen::reactor::Engine;
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;

use snode::{build_server, TestFs};

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// A deterministic id built from the string "toy": three bytes and
/// zero padding, so the 32-hex-char id is stable across tests.
fn toy_id() -> [u8; 16] {
    let mut id = [0u8; 16];
    id[0] = b't';
    id[1] = b'o';
    id[2] = b'y';
    id
}

fn fresh_payload() -> Vec<u8> {
    vec![0x5A; 4096]
}

fn temp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "toy-snode-test-{}-{}",
        tag,
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

struct Harness {
    engine: Engine,
    client: Session<BatchIoUring>,
    dir: PathBuf,
}

fn setup(tag: &str) -> Harness {
    let dir = temp_dir(tag);
    let fs = Arc::new(TestFs::new(dir.clone()).unwrap());

    let bearer =
        BatchIoUring::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap(), 65536).unwrap();
    let server_addr = bearer.local_addr();

    let mut server = build_server(bearer, fs, None);

    let mut engine = Engine::new();
    engine.exec.spawn(move |now| {
        if server.poll(now).is_empty() {
            shinkansen::reactor::TaskStatus::Quiet
        } else {
            shinkansen::reactor::TaskStatus::Ready
        }
    });

    let client_bearer =
        BatchIoUring::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap(), 65536).unwrap();
    let client = Session::client(client_bearer, Budget::new(64, 65536), server_addr);

    Harness {
        engine,
        client,
        dir,
    }
}

fn list_ids(body: &[u8]) -> Vec<[u8; 16]> {
    if body.len() < 4 {
        return Vec::new();
    }
    let count = u32::from_le_bytes([body[0], body[1], body[2], body[3]]);
    let mut off = 4usize;
    let mut ids = Vec::new();
    for _ in 0..count {
        if off + 16 > body.len() {
            break;
        }
        let mut id = [0u8; 16];
        id.copy_from_slice(&body[off..off + 16]);
        ids.push(id);
        off += 16;
    }
    ids
}

impl Harness {
    fn run(&mut self, op: u8, body: &[u8]) -> Result<Reply, String> {
        let deadline = Instant::now() + Duration::from_secs(5);
        // Fresh harness client: engine+client polls drive the
        // HELLO exchange; submit once established.
        loop {
            match self.client.submit_small(op, 0, 0, body, 5_000, now_ms(), false) {
                Ok(_) => break,
                Err(SubmitError::Handshake) => {
                    let now = now_ms();
                    self.engine.poll(now);
                    let _ = self.client.poll(now);
                    if Instant::now() >= deadline {
                        return Err("handshake deadline exceeded".to_string());
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(e) => return Err(format!("submit: {:?}", e)),
            }
        }
        loop {
            let now = now_ms();
            self.engine.poll(now);
            for ev in self.client.poll(now) {
                match ev {
                    Event::Completed { reply, .. } => return Ok(reply),
                    Event::TimedOut { .. } => return Err("timed out".to_string()),
                    _ => {}
                }
            }
            if Instant::now() >= deadline {
                return Err("wall deadline exceeded".to_string());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn put(&mut self, id: &[u8; 16], payload: &[u8]) -> Result<Reply, String> {
        let mut body = Vec::with_capacity(16 + payload.len());
        body.extend_from_slice(id);
        body.extend_from_slice(payload);
        self.run(0x10, &body)
    }

    fn get(&mut self, id: &[u8; 16]) -> Result<Reply, String> {
        self.run(0x11, id)
    }

    fn list(&mut self) -> Result<Vec<[u8; 16]>, String> {
        let reply = self.run(0x12, &[])?;
        match reply {
            Reply::Ok { body } => Ok(list_ids(&body)),
            other => Err(format!("list failed: {:?}", other)),
        }
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn put_chunk_then_get_chunk_round_trip() {
    let mut h = setup("roundtrip");
    let id = toy_id();
    let payload = fresh_payload();

    let reply = h.put(&id, &payload).unwrap();
    match reply {
        Reply::Ok { body } => assert_eq!(&body[..], b"ok"),
        other => panic!("put must return ok, got {:?}", other),
    }

    let reply = h.get(&id).unwrap();
    match reply {
        Reply::Ok { body } => {
            assert_eq!(
                &body[..],
                &fresh_payload()[..],
                "get reply payload must match the put body"
            );
        }
        other => panic!("get must return ok, got {:?}", other),
    }

    let ids = h.list().unwrap();
    assert!(ids.contains(&id), "list must contain the id");

    let never_stored = [0xAA; 16];
    let reply = h.get(&never_stored).unwrap();
    match reply {
        Reply::Err { code, .. } => assert_eq!(
            code,
            shinkansen::rpc::dispatch::CODE_NOT_FOUND,
            "never-stored get must be NOT_FOUND"
        ),
        other => panic!("never-stored get must be an Err reply, got {:?}", other),
    }
}

#[test]
fn a_chunk_round_trips_repeatedly_under_replay() {
    let mut h = setup("replay");
    let id = toy_id();
    let payload = fresh_payload();

    let reply = h.put(&id, &payload).unwrap();
    match reply {
        Reply::Ok { .. } => {}
        other => panic!("first put must return ok, got {:?}", other),
    }
    let reply = h.put(&id, &payload).unwrap();
    match reply {
        Reply::Ok { .. } => {}
        other => panic!("second put must return ok, got {:?}", other),
    }

    let ids = h.list().unwrap();
    assert_eq!(
        ids.iter().filter(|i| **i == id).count(),
        1,
        "list must contain the id once"
    );
}
