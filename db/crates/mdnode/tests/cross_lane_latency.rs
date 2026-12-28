//! Regression test proving `mdnode` cross-lane steering wakes immediately via
//! `LaneWaker` (`eventfd`) instead of hitting the legacy 5 ms `IDLE_WAIT_US` floor.

use std::io::{Read, Write};
use std::net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use morzedb_mdnode::{MdnodeConfig, MdnodeServer};
use morzedb_proto::{
    decode_response, encode_request_envelope, RequestEnvelope, RpcRequest, RpcResponse,
    MAX_FRAME_BYTES,
};

fn send_rpc(stream: &mut TcpStream, req: RpcRequest) -> RpcResponse {
    let env = RequestEnvelope::new(req);
    let payload = encode_request_envelope(&env).expect("encode request");
    let len = u32::try_from(payload.len()).expect("len u32");
    stream.write_all(&len.to_le_bytes()).expect("write len");
    stream.write_all(&payload).expect("write payload");
    stream.flush().expect("flush");

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).expect("read resp len");
    let resp_len = u32::from_le_bytes(len_buf) as usize;
    assert!(resp_len > 0 && resp_len <= MAX_FRAME_BYTES);
    let mut resp_buf = vec![0u8; resp_len];
    stream.read_exact(&mut resp_buf).expect("read resp body");
    decode_response(&resp_buf).expect("decode response")
}

#[test]
fn two_lane_cross_lane_latency_under_2ms() {
    let mut cfg = MdnodeConfig::default();
    cfg.node_id = 1;
    cfg.bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    cfg.lanes = 2;

    let (mut server, _store) = MdnodeServer::start_in_memory(cfg).expect("start 2-lane mdnode");
    let addr = server.local_addr();

    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(2)).expect("connect");
    stream.set_nodelay(true).expect("set_nodelay");
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("read timeout");
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .expect("write timeout");

    // On a 2-lane server, `Health` routes to lane 0 and `Query` on shard 1
    // routes to lane 1. Regardless of which lane accepted `stream`, one of
    // these two RPCs is guaranteed to steer across `CrossLaneMesh`!
    // Warm up both paths first.
    for _ in 0..4 {
        match send_rpc(&mut stream, RpcRequest::Health) {
            RpcResponse::Health { status, .. } => assert_eq!(status, "ok"),
            other => panic!("unexpected health response: {other:?}"),
        }
        let _ = send_rpc(
            &mut stream,
            RpcRequest::Query {
                shard_id: 1,
                route_epoch: 0,
                sql: "SELECT 1".to_string(),
                params: Vec::new(),
                limit: 10,
                cursor: Vec::new(),
            },
        );
    }

    const SAMPLES: usize = 64;
    let mut health_us = Vec::with_capacity(SAMPLES);
    let mut query_us = Vec::with_capacity(SAMPLES);

    for _ in 0..SAMPLES {
        let t0 = Instant::now();
        match send_rpc(&mut stream, RpcRequest::Health) {
            RpcResponse::Health { status, .. } => assert_eq!(status, "ok"),
            other => panic!("unexpected health response: {other:?}"),
        }
        health_us.push(t0.elapsed().as_micros() as u64);

        let t1 = Instant::now();
        let _ = send_rpc(
            &mut stream,
            RpcRequest::Query {
                shard_id: 1,
                route_epoch: 0,
                sql: "SELECT 1".to_string(),
                params: Vec::new(),
                limit: 10,
                cursor: Vec::new(),
            },
        );
        query_us.push(t1.elapsed().as_micros() as u64);
    }

    health_us.sort_unstable();
    query_us.sort_unstable();
    let p50_h = health_us[SAMPLES / 2];
    let p99_h = health_us[(SAMPLES * 99) / 100];
    let p50_q = query_us[SAMPLES / 2];
    let p99_q = query_us[(SAMPLES * 99) / 100];

    eprintln!(
        "2-lane mdnode latency: health(lane0) p50={p50_h}us p99={p99_h}us | query(shard1/lane1) p50={p50_q}us p99={p99_q}us"
    );

    // At least one of the two paths crossed lanes; BOTH must have p50 well under 2 ms.
    assert!(
        p50_h < 2_000,
        "health p50={p50_h}us exceeded 2000us (old 5ms IDLE_WAIT_US floor?)"
    );
    assert!(
        p50_q < 2_000,
        "query p50={p50_q}us exceeded 2000us (old 5ms IDLE_WAIT_US floor?)"
    );

    drop(stream);
    server.shutdown();
}
