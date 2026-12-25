//! Fibers over the sim bearer, executor-native composition: a
//! stackful fiber (`FiberTask`) drives sequential RPCs (call,
//! streamed call, timeout) while the `SessionBridge` task owns the
//! session underneath. Deterministic: one thread pumps both sides
//! on a virtual clock (docs/reactor/coroutines.md).

mod support;

use std::sync::{Arc, Mutex};

use shinkansen::client::session::Session;
use shinkansen::reactor::{Executor, Fiber, FiberApi, FiberStop, FiberTask, SessionBridge};
use shinkansen::rpc::dispatch::{HandlerOutcome, Reply, Request, RpcHandler};
use shinkansen::transport::Budget;
use support::sim::{SimBearer, SimNet};

struct Echo;
impl RpcHandler for Echo {
    fn name(&self) -> &'static str {
        "echo"
    }
    fn tag(&self) -> u8 {
        0x01
    }
    fn handle(&mut self, req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Reply(Reply::ok(req.payload.to_vec()))
    }
}

struct Streamer;
impl RpcHandler for Streamer {
    fn name(&self) -> &'static str {
        "streamer"
    }
    fn tag(&self) -> u8 {
        0x02
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Stream(vec![
            Reply::chunk(b"one".to_vec()),
            Reply::chunk(b"two".to_vec()),
            Reply::chunk(b"three".to_vec()),
        ])
    }
}

struct Never;
impl RpcHandler for Never {
    fn name(&self) -> &'static str {
        "never"
    }
    fn tag(&self) -> u8 {
        0x03
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        HandlerOutcome::Pending
    }
}

fn fiber_body(api: &FiberApi<'_>, results: &Arc<Mutex<Vec<String>>>) -> Result<(), FiberStop> {
    use shinkansen::reactor::FiberRpcError;
    let mut out = results.lock().unwrap();
    // 1. Plain call.
    match api.call(0x01, b"ping".to_vec(), 5_000) {
        Ok(reply) => out.push(format!(
            "call:{}:{}",
            reply.status,
            String::from_utf8_lossy(&reply.body)
        )),
        Err(e) => out.push(format!("call err: {e:?}")),
    }
    drop(out);
    // 2. Streamed call collected to one buffer.
    let mut collected: Vec<u8> = Vec::new();
    let mut stream_err: Option<String> = None;
    match api.call_stream(0x02, b"go".to_vec(), 5_000) {
        Ok(rid) => loop {
            match api.next_chunk(rid) {
                Ok(Some(bytes)) => collected.extend_from_slice(&bytes),
                Ok(None) => break,
                Err(FiberRpcError::Stop(s)) => return Err(s),
                Err(e) => {
                    stream_err = Some(format!("{e:?}"));
                    break;
                }
            }
        },
        Err(FiberRpcError::Stop(s)) => return Err(s),
        Err(e) => stream_err = Some(format!("{e:?}")),
    }
    {
        let mut out = results.lock().unwrap();
        match stream_err {
            Some(e) => out.push(format!("stream err: {e}")),
            None => out.push(format!("stream:{}", String::from_utf8_lossy(&collected))),
        }
    }
    // 3. Timeout: the handler never replies; the call's own
    // deadline (50 ms of virtual clock) fires.
    let timed = api.call(0x03, Vec::new(), 50);
    results.lock().unwrap().push(match timed {
        Err(shinkansen::reactor::FiberRpcError::TimedOut) => "timeout".to_string(),
        Ok(r) => format!("unexpected reply status={}", r.status),
        Err(e) => format!("other err: {e:?}"),
    });
    Ok(())
}

#[test]
fn fiber_task_on_executor_drives_call_stream_and_timeout() {
    let net = SimNet::shared();
    let mut server = Session::server(SimBearer::new(&net, 20), Budget::new(64, 65536));
    server.add_handler(Box::new(Echo));
    server.add_handler(Box::new(Streamer));
    server.add_handler(Box::new(Never));

    let client = Session::client(SimBearer::new(&net, 30), Budget::new(64, 65536), 20u32);
    let bridge = SessionBridge::new(client, |_| 20u32);
    let shared = bridge.shared();
    let handle = bridge.spawn_handle();

    let results: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let mut ex = Executor::new();
    ex.spawn(bridge);
    let results2 = Arc::clone(&results);
    handle.request(Fiber::new(move |api| fiber_body(api, &results2)));
    for fiber in handle.take_queued() {
        ex.spawn(FiberTask::new(fiber, shared.clone()));
    }

    for now in 0..100_000u64 {
        let _ = server.poll(now);
        ex.poll(now);
        if handle.all_done() {
            break;
        }
    }
    assert!(handle.all_done(), "fiber finished");
    let got = results.lock().unwrap();
    assert_eq!(
        *got,
        vec![
            "call:0:ping".to_string(),
            "stream:onetwothree".to_string(),
            "timeout".to_string(),
        ]
    );
}
