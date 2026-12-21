//! The thread-per-core io_uring lanes: two lanes, one chunk per lane,
//! the same shape as the toy snode (same hashed routing, same put/get
//! round trips, same handlers) over the io_uring transport.

use std::net::SocketAddr;
use shinkansen::bearer::BatchIoUring;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shinkansen::bearer::IoUringTransport;
use shinkansen::client::{Session, SubmitError};
use shinkansen::rpc::dispatch::{Event, Reply};
use shinkansen::transport::Budget;

use shinkansen::reactor::threads::spawn_lanes;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn fnv1a(id: &[u8; 16]) -> u64 {
    let mut hash: u64 = 1469598103934665603;
    for &b in id {
        hash ^= b as u64;
        hash = hash.wrapping_mul(1099511628211);
    }
    hash
}

fn lane_for(id: &[u8; 16], lanes: u32) -> u32 {
    (fnv1a(id) as u32) % lanes
}

fn candidate_id(i: u32) -> [u8; 16] {
    let mut id = [0x5Au8; 16];
    id[..8].copy_from_slice(&(i as u64).to_le_bytes());
    id
}

fn id_for_lane(target_lane: u32, lanes: u32) -> [u8; 16] {
    let mut i = 0u32;
    loop {
        let id = candidate_id(i);
        if lane_for(&id, lanes) == target_lane {
            return id;
        }
        i += 1;
    }
}

type Store = Arc<Mutex<Vec<([u8; 16], Vec<u8>)>>>;

fn toy_server(transport: IoUringTransport, store: Store) -> Session<IoUringTransport> {
    let mut server = Session::server(transport, Budget::new(64, 65536));

    let f1 = store.clone();
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x10,
        "put_chunk",
        move |req: &shinkansen::rpc::dispatch::Request<'_>| {
            let body = req.payload;
            if body.len() < 16 {
                return Reply::err(0x0004, "payload shorter than 16 bytes");
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(&body[..16]);
            let data = &body[16..];
            let mut cells = f1.lock().unwrap();
            cells.retain(|(k, _)| k != &id);
            cells.push((id, data.to_vec()));
            Reply::ok(b"ok".to_vec())
        }
    )));

    let f2 = store.clone();
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x11,
        "get_chunk",
        move |req: &shinkansen::rpc::dispatch::Request<'_>| {
            let body = req.payload;
            if body.len() != 16 {
                return Reply::err(0x0004, "payload must be 16 bytes");
            }
            let mut id = [0u8; 16];
            id.copy_from_slice(body);
            let cells = f2.lock().unwrap();
            if let Some((_, payload)) = cells.iter().find(|(k, _)| k == &id) {
                let mut out = Vec::with_capacity(1 + payload.len());
                out.push(0u8);
                out.extend_from_slice(payload);
                Reply::ok(out)
            } else {
                Reply::ok(vec![1u8])
            }
        }
    )));

    let f3 = store.clone();
    server.add_handler(Box::new(shinkansen::rpc_op!(
        0x12,
        "list_chunks",
        move |_req: &shinkansen::rpc::dispatch::Request<'_>| {
            let cells = f3.lock().unwrap();
            let count = cells.len() as u32;
            let mut out = Vec::with_capacity(4 + cells.len() * 16);
            out.extend_from_slice(&count.to_le_bytes());
            for (id, _) in cells.iter() {
                out.extend_from_slice(id);
            }
            Reply::ok(out)
        }
    )));

    server
}

fn round_trip(
    port: u16,
    peer_slot: Arc<Mutex<Option<SocketAddr>>>,
    op: u8,
    body: &[u8],
) -> Result<Reply, String> {
    let addr: SocketAddr = format!("127.0.0.1:{}", port).parse().unwrap();
    let bearer = BatchIoUring::bind("127.0.0.1:0".parse::<SocketAddr>().unwrap(), 65536)
        .map_err(|e| format!("client bind: {}", e))?;
    let client_addr = bearer.local_addr();
    *peer_slot.lock().unwrap() = Some(client_addr);
    let mut client = Session::client(bearer, Budget::new(64, 65536), addr);
    let deadline = Instant::now() + Duration::from_secs(5);
    // Fresh client per call: poll drives the HELLO exchange (the
    // lane engine ACKs it); submit once established.
    loop {
        match client.submit_small(op, 0, 0, body, 5_000, now_ms(), false) {
            Ok(_) => break,
            Err(SubmitError::Handshake) => {
                let _ = client.poll(now_ms());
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
        for ev in client.poll(now) {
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

fn list_ids(reply: &Reply) -> Vec<[u8; 16]> {
    match reply {
        Reply::Ok { body } => {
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
        other => panic!("list must return ok, got {:?}", other),
    }
}

#[test]
fn two_lanes_round_trip_and_land_on_the_hashed_lane() {
    let peer_slots: Vec<Arc<Mutex<Option<SocketAddr>>>> =
        (0..2).map(|_| Arc::new(Mutex::new(None))).collect();
    let _peer_slots_capture = peer_slots.clone();
    let stores: Vec<Store> = (0..2).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();

    let port_slot: Arc<Mutex<Vec<(usize, SocketAddr)>>> = Arc::new(Mutex::new(Vec::new()));
    let port_slot_capture = port_slot.clone();

    let lanes = spawn_lanes(
        2,
        move |i| {
            let transport = IoUringTransport::bind("127.0.0.1:0".parse().unwrap(), 65536)
                .expect("transport bind");
            let local = transport.local_addr();
            port_slot_capture.lock().unwrap().push((i, local));
            toy_server(transport, stores[i].clone())
        },
        port_slot,
    )
    .expect("spawn_lanes");

    assert_eq!(lanes.lanes.len(), 2, "two lanes must be spawned");

    let lane0_id = id_for_lane(0, 2);
    let lane1_id = id_for_lane(1, 2);
    assert_eq!(lane_for(&lane0_id, 2), 0, "lane0 id must route to lane 0");
    assert_eq!(lane_for(&lane1_id, 2), 1, "lane1 id must route to lane 1");

    let port0 = lanes.lanes[0].port;
    let port1 = lanes.lanes[1].port;

    let payload0 = vec![0x42u8; 4096];
    let payload1 = vec![0x24u8; 4096];

    let mut body0 = Vec::with_capacity(16 + payload0.len());
    body0.extend_from_slice(&lane0_id);
    body0.extend_from_slice(&payload0);
    let reply = round_trip(port0, peer_slots[0].clone(), 0x10, &body0)
        .expect("put lane 0 chunk");
    match reply {
        Reply::Ok { body } => assert_eq!(body, b"ok".to_vec()),
        other => panic!("put must return ok, got {:?}", other),
    }

    let mut body1 = Vec::with_capacity(16 + payload1.len());
    body1.extend_from_slice(&lane1_id);
    body1.extend_from_slice(&payload1);
    let reply = round_trip(port1, peer_slots[1].clone(), 0x10, &body1)
        .expect("put lane 1 chunk");
    match reply {
        Reply::Ok { body } => assert_eq!(body, b"ok".to_vec()),
        other => panic!("put must return ok, got {:?}", other),
    }

    let reply = round_trip(port0, peer_slots[0].clone(), 0x11, &lane0_id)
        .expect("get lane 0 chunk");
    match reply {
        Reply::Ok { body } => {
            assert_eq!(body[0], 0u8, "lane 0 get must start with status 0");
            assert_eq!(&body[1..], &payload0[..], "lane 0 get payload must match");
        }
        other => panic!("lane 0 get must return ok, got {:?}", other),
    }

    let reply = round_trip(port1, peer_slots[1].clone(), 0x11, &lane1_id)
        .expect("get lane 1 chunk");
    match reply {
        Reply::Ok { body } => {
            assert_eq!(body[0], 0u8, "lane 1 get must start with status 0");
            assert_eq!(&body[1..], &payload1[..], "lane 1 get payload must match");
        }
        other => panic!("lane 1 get must return ok, got {:?}", other),
    }

    let reply = round_trip(port0, peer_slots[0].clone(), 0x12, &[])
        .expect("list lane 0");
    let ids0 = list_ids(&reply);
    assert!(ids0.contains(&lane0_id), "lane 0 list must contain lane 0 id");
    assert!(!ids0.contains(&lane1_id), "lane 0 list must not contain lane 1 id");

    let reply = round_trip(port1, peer_slots[1].clone(), 0x12, &[])
        .expect("list lane 1");
    let ids1 = list_ids(&reply);
    assert!(ids1.contains(&lane1_id), "lane 1 list must contain lane 1 id");
    assert!(!ids1.contains(&lane0_id), "lane 1 list must not contain lane 0 id");
}
