use super::*;
use cnode::map::{PoolPolicy, ProtectionSpec};
use cnode::wire::MORZE_PROTOCOL_VERSION;
use shinkansen::rpc::dispatch::{HandlerOutcome, Request, RpcHandler};

struct StatusHandler {
    version: u32,
    not_leader_hint: Option<SocketAddr>,
}

impl RpcHandler for StatusHandler {
    fn name(&self) -> &'static str {
        "status"
    }
    fn tag(&self) -> u8 {
        OP_STATUS
    }
    fn handle(&mut self, _req: &Request<'_>) -> HandlerOutcome {
        if let Some(hint) = self.not_leader_hint {
            return HandlerOutcome::Reply(Reply::Err {
                code: CODE_NOT_LEADER,
                message: format!("leader={hint}"),
            });
        }
        let status = CnodeStatus {
            node_id: 1,
            role: "Leader".to_string(),
            leader_id: 1,
            leader_addr: None,
            term: 1,
            commit_index: 42,
            applied_index: 42,
            map_epoch: 7,
            nodes: 1,
            pools: 0,
            protocol_version: self.version,
        };
        HandlerOutcome::Reply(Reply::Ok {
            body: bytes::Bytes::from(status.to_capnp()),
        })
    }
}

#[test]
fn sansio_cnode_rotates_on_not_leader_and_checks_version() {
    let follower_addr: SocketAddr = "127.0.0.1:21001".parse().unwrap();
    let leader_addr: SocketAddr = "127.0.0.1:21002".parse().unwrap();
    let client_addr: SocketAddr = "127.0.0.1:21000".parse().unwrap();

    let mut follower =
        Session::server(QueueBearer::new(FRAME_SIZE, 64), Budget::new(8, DEFAULT_MTU));
    follower.add_handler(Box::new(StatusHandler {
        version: MORZE_PROTOCOL_VERSION,
        not_leader_hint: Some(leader_addr),
    }));
    let mut leader =
        Session::server(QueueBearer::new(FRAME_SIZE, 64), Budget::new(8, DEFAULT_MTU));
    leader.add_handler(Box::new(StatusHandler {
        version: MORZE_PROTOCOL_VERSION,
        not_leader_hint: None,
    }));

    let mut core =
        CnodeClientCore::new_sansio(vec![follower_addr, leader_addr], 64).expect("sansio cnode");
    let op_id = core.submit(CnodeOp::Status, 0);

    let mut tx = Vec::new();
    let mut done = Vec::new();
    for now_ms in 0u64..80 {
        core.poll_into(now_ms, &mut done);
        if !done.is_empty() {
            break;
        }
        tx.clear();
        core.drain_tx(&mut tx);
        for (dst, pkt) in tx.drain(..) {
            if dst == follower_addr {
                follower.bearer_ref_mut().push_rx(client_addr, pkt);
            } else if dst == leader_addr {
                leader.bearer_ref_mut().push_rx(client_addr, pkt);
            }
        }
        let _ = follower.poll(now_ms);
        let _ = leader.poll(now_ms);
        follower.bearer_ref_mut().drain_tx(&mut tx);
        for (_, pkt) in tx.drain(..) {
            core.push_rx(follower_addr, pkt);
        }
        leader.bearer_ref_mut().drain_tx(&mut tx);
        for (_, pkt) in tx.drain(..) {
            core.push_rx(leader_addr, pkt);
        }
    }
    assert_eq!(done.len(), 1);
    assert_eq!(done[0].op_id, op_id);
    match &done[0].outcome {
        CnodeOutcome::Status(s) => assert_eq!(s.map_epoch, 7),
        other => panic!("expected Status outcome, got {other:?}"),
    }
    assert_eq!(core.leader_addr(), leader_addr);
}

#[test]
fn sansio_cnode_stream_chunk_and_completed_reassemble_status() {
    let leader_addr: SocketAddr = "127.0.0.1:21010".parse().unwrap();
    let mut core = CnodeClientCore::new_sansio(vec![leader_addr], 64).expect("sansio cnode");
    let op_id = core.submit(CnodeOp::Status, 0);
    let mut active = core.queue.pop_front().expect("queued op");
    active.req_id = Some(99);
    core.active = Some(active);

    let status = CnodeStatus {
        node_id: 3,
        role: "Leader".to_string(),
        leader_id: 3,
        leader_addr: None,
        term: 5,
        commit_index: 12,
        applied_index: 12,
        map_epoch: 19,
        nodes: 2,
        pools: 1,
        protocol_version: MORZE_PROTOCOL_VERSION,
    };
    let raw = status.to_capnp();
    let mid = raw.len() / 2;
    core.on_session_event(
        Event::StreamChunk {
            request_id: 99,
            message_seq: 0,
            reply: Reply::Chunk {
                body: bytes::Bytes::copy_from_slice(&raw[..mid]),
            },
        },
        10,
    );
    core.on_session_event(
        Event::StreamChunk {
            request_id: 99,
            message_seq: 1,
            reply: Reply::Chunk {
                body: bytes::Bytes::copy_from_slice(&raw[mid..]),
            },
        },
        11,
    );
    core.on_session_event(
        Event::StreamCompleted {
            request_id: 99,
            delivered: 2,
        },
        12,
    );

    let done = core.completions.pop_front().expect("stream completion");
    assert_eq!(done.op_id, op_id);
    match done.outcome {
        CnodeOutcome::Status(s) => {
            assert_eq!(s.node_id, 3);
            assert_eq!(s.map_epoch, 19);
        }
        other => panic!("expected Status outcome, got {other:?}"),
    }
}

#[test]
fn sansio_cnode_list_ops_encode_cursor() {
    let addr: SocketAddr = "127.0.0.1:21020".parse().unwrap();
    let mut core = CnodeClientCore::new_sansio(vec![addr], 64).expect("sansio cnode");
    core.submit(
        CnodeOp::KvList {
            prefix: "p/".to_string(),
            cursor: "p/abc".to_string(),
            limit: 17,
        },
        0,
    );
    let kv_op = core.queue.pop_front().expect("kv op");
    let kv_req = KvListReq::from_capnp(&kv_op.payload).expect("decode KvListReq");
    assert_eq!(kv_req.prefix, "p/");
    assert_eq!(kv_req.cursor, "p/abc");
    assert_eq!(kv_req.limit, 17);

    core.submit(
        CnodeOp::LeaseList {
            prefix: "l/".to_string(),
            cursor: "l/xyz".to_string(),
            limit: 9,
        },
        0,
    );
    let lease_op = core.queue.pop_front().expect("lease op");
    let lease_req = LeaseListReq::from_capnp(&lease_op.payload).expect("decode LeaseListReq");
    assert_eq!(lease_req.prefix, "l/");
    assert_eq!(lease_req.cursor, "l/xyz");
    assert_eq!(lease_req.limit, 9);
}

#[test]
fn sansio_cnode_propose_wraps_envelope_with_monotonic_seq() {
    let addr: SocketAddr = "127.0.0.1:21030".parse().unwrap();
    let mut core = CnodeClientCore::new_sansio(vec![addr], 64).expect("sansio cnode");
    assert_ne!(core.client_id(), 0);

    let spec = ProtectionSpec::Replicate { n: 1, w: 1 };
    let policy = PoolPolicy {
        device_class: None,
        failure_domain_level: "rack".to_string(),
        flush_policy: diskio::FlushPolicy::Fsync,
        default_protection: spec,
        allowed_protections: vec![spec],
        max_bytes: None,
        domain_constraints: Vec::new(),
        is_meta: false,
    };
    let cmd = CnodeCommand::CreatePool {
        pool_id: 1,
        name: "p1".to_string(),
        policy,
        pg_count: 4,
    };
    core.submit_propose(cmd.clone(), 0);
    core.submit_propose(cmd, 0);

    let op1 = core.queue.pop_front().expect("op1");
    let op2 = core.queue.pop_front().expect("op2");
    let env1 = ProposeEnvelope::from_capnp(&op1.payload).expect("decode env1");
    let env2 = ProposeEnvelope::from_capnp(&op2.payload).expect("decode env2");
    assert_eq!(env1.client_id, core.client_id());
    assert_eq!(env2.client_id, core.client_id());
    assert_eq!(env1.proposal_seq, 1);
    assert_eq!(env2.proposal_seq, 2);
}

#[test]
fn sansio_cnode_sync_map_handles_unchanged_deltas_and_chunks() {
    let addr: SocketAddr = "127.0.0.1:21040".parse().unwrap();
    let mut core = CnodeClientCore::new_sansio(vec![addr], 64).expect("sansio cnode");

    // 1. Unchanged -> MapOpt(None)
    let op_id = core.submit(CnodeOp::SyncMap { since_epoch: 5 }, 0);
    let mut active = core.queue.pop_front().expect("sync op");
    let req = GetMapReq::from_capnp(&active.payload).expect("decode GetMapReq");
    assert_eq!(req.since_epoch, 5);
    active.req_id = Some(1);
    core.active = Some(active);
    let unchanged = GetMapResp {
        map_epoch: 5,
        body: GetMapBody::Unchanged,
    }
    .to_capnp();
    core.on_session_event(
        Event::Completed {
            request_id: 1,
            reply: Reply::Ok {
                body: bytes::Bytes::from(unchanged),
            },
        },
        1,
    );
    let done = core.completions.pop_front().expect("unchanged completion");
    assert_eq!(done.op_id, op_id);
    assert!(matches!(done.outcome, CnodeOutcome::MapOpt(None)));

    // 2. Deltas -> MapDeltas
    let op_id = core.submit(CnodeOp::SyncMap { since_epoch: 5 }, 0);
    let mut active = core.queue.pop_front().expect("sync op");
    active.req_id = Some(2);
    core.active = Some(active);
    let deltas = GetMapResp {
        map_epoch: 6,
        body: GetMapBody::Deltas(Vec::new()),
    }
    .to_capnp();
    core.on_session_event(
        Event::Completed {
            request_id: 2,
            reply: Reply::Ok {
                body: bytes::Bytes::from(deltas),
            },
        },
        2,
    );
    let done = core.completions.pop_front().expect("deltas completion");
    assert_eq!(done.op_id, op_id);
    assert!(matches!(
        done.outcome,
        CnodeOutcome::MapDeltas { map_epoch: 6, deltas } if deltas.is_empty()
    ));

    // 3. Multi-chunk full map -> MapOpt(Some(map))
    let mut map = ClusterMap::new(1);
    map.map_epoch = 9;
    let raw = map.to_capnp();
    let mid = raw.len() / 2;
    let op_id = core.submit(CnodeOp::SyncMap { since_epoch: 5 }, 0);
    let mut active = core.queue.pop_front().expect("sync op");
    active.req_id = Some(3);
    core.active = Some(active);
    let chunk0 = GetMapResp {
        map_epoch: 9,
        body: GetMapBody::Chunk {
            offset: 0,
            total_bytes: raw.len() as u32,
            has_more: true,
            data: raw[..mid].to_vec(),
        },
    }
    .to_capnp();
    core.on_session_event(
        Event::Completed {
            request_id: 3,
            reply: Reply::Ok {
                body: bytes::Bytes::from(chunk0),
            },
        },
        3,
    );
    let mut next = core.active.take().expect("active for chunk 1");
    let next_req = GetMapReq::from_capnp(&next.payload).expect("decode next GetMapReq");
    assert_eq!(next_req.since_epoch, 0);
    assert_eq!(next_req.chunk_offset, mid as u32);
    assert_eq!(next_req.expected_epoch, 9);
    next.req_id = Some(4);
    core.active = Some(next);
    let chunk1 = GetMapResp {
        map_epoch: 9,
        body: GetMapBody::Chunk {
            offset: mid as u32,
            total_bytes: raw.len() as u32,
            has_more: false,
            data: raw[mid..].to_vec(),
        },
    }
    .to_capnp();
    core.on_session_event(
        Event::Completed {
            request_id: 4,
            reply: Reply::Ok {
                body: bytes::Bytes::from(chunk1),
            },
        },
        4,
    );
    let done = core.completions.pop_front().expect("chunked map completion");
    assert_eq!(done.op_id, op_id);
    match done.outcome {
        CnodeOutcome::MapOpt(Some(got)) => assert_eq!(got.map_epoch, 9),
        other => panic!("expected MapOpt(Some(_)), got {other:?}"),
    }
}

#[test]
fn sansio_cnode_sync_map_restart_disables_shortcuts() {
    let addr: SocketAddr = "127.0.0.1:21041".parse().unwrap();
    let mut core = CnodeClientCore::new_sansio(vec![addr], 64).expect("sansio cnode");
    let op_id = core.submit(CnodeOp::SyncMap { since_epoch: 3 }, 0);
    let mut active = core.queue.pop_front().expect("sync op");
    active.req_id = Some(1);
    core.active = Some(active);

    // Server returns non-zero initial offset, forcing a restart with since_epoch=0.
    let bad_chunk = GetMapResp {
        map_epoch: 4,
        body: GetMapBody::Chunk {
            offset: 8,
            total_bytes: 16,
            has_more: true,
            data: vec![0u8; 8],
        },
    }
    .to_capnp();
    core.on_session_event(
        Event::Completed {
            request_id: 1,
            reply: Reply::Ok {
                body: bytes::Bytes::from(bad_chunk),
            },
        },
        1,
    );
    let mut restarted = core.active.take().expect("restarted active op");
    let req = GetMapReq::from_capnp(&restarted.payload).expect("decode restart req");
    assert_eq!(req.since_epoch, 0);
    assert_eq!(req.chunk_offset, 0);
    restarted.req_id = Some(2);
    core.active = Some(restarted);

    // A restarted full fetch must reject Unchanged instead of returning MapOpt(None).
    let unchanged = GetMapResp {
        map_epoch: 4,
        body: GetMapBody::Unchanged,
    }
    .to_capnp();
    core.on_session_event(
        Event::Completed {
            request_id: 2,
            reply: Reply::Ok {
                body: bytes::Bytes::from(unchanged),
            },
        },
        2,
    );
    let done = core.completions.pop_front().expect("restart error");
    assert_eq!(done.op_id, op_id);
    assert!(matches!(
        done.outcome,
        CnodeOutcome::Error(CnodeClientError::UnexpectedReply("GetMapResp::Chunk"))
    ));
}

#[test]
fn sansio_cnode_list_and_propose_validation_parity() {
    let addr: SocketAddr = "127.0.0.1:21042".parse().unwrap();
    let mut core = CnodeClientCore::new_sansio(vec![addr], 64).expect("sansio cnode");

    // KvList with has_more=true and empty cursor must fail.
    let op_id = core.submit(
        CnodeOp::KvList {
            prefix: String::new(),
            cursor: String::new(),
            limit: 10,
        },
        0,
    );
    let mut active = core.queue.pop_front().expect("kv list op");
    active.req_id = Some(1);
    core.active = Some(active);
    let bad_kv = KvListResp {
        entries: Vec::new(),
        has_more: true,
        next_cursor: String::new(),
    }
    .to_capnp();
    core.on_session_event(
        Event::Completed {
            request_id: 1,
            reply: Reply::Ok {
                body: bytes::Bytes::from(bad_kv),
            },
        },
        1,
    );
    let done = core.completions.pop_front().expect("kv list error");
    assert_eq!(done.op_id, op_id);
    assert!(matches!(
        done.outcome,
        CnodeOutcome::Error(CnodeClientError::Proto(ref m)) if m == "non-advancing pagination cursor"
    ));

    // LeaseList with has_more=false clears bogus next_cursor.
    let op_id = core.submit(
        CnodeOp::LeaseList {
            prefix: String::new(),
            cursor: String::new(),
            limit: 10,
        },
        0,
    );
    let mut active = core.queue.pop_front().expect("lease list op");
    active.req_id = Some(2);
    core.active = Some(active);
    let lease_resp = LeaseListResp {
        records: Vec::new(),
        has_more: false,
        next_cursor: "stale".to_string(),
    }
    .to_capnp();
    core.on_session_event(
        Event::Completed {
            request_id: 2,
            reply: Reply::Ok {
                body: bytes::Bytes::from(lease_resp),
            },
        },
        2,
    );
    let done = core.completions.pop_front().expect("lease list ok");
    assert_eq!(done.op_id, op_id);
    assert!(matches!(
        done.outcome,
        CnodeOutcome::LeaseList { leases, next_cursor } if leases.is_empty() && next_cursor.is_empty()
    ));

    // Propose accepts 0 bytes (-> 0), 8 bytes, and rejects 4 or 9 bytes.
    let env = ProposeEnvelope {
        client_id: 1,
        proposal_seq: 1,
        command: CnodeCommand::ReleaseLease {
            key: "k".to_string(),
            owner: 1,
            lease_epoch: 1,
        },
    };
    for (req_id, payload, expected) in [
        (10u64, vec![], Some(0u64)),
        (11u64, 42u64.to_le_bytes().to_vec(), Some(42u64)),
        (12u64, vec![1, 2, 3, 4], None),
        (13u64, vec![0; 9], None),
    ] {
        let id = core.submit(CnodeOp::ProposeEnvelope(env.clone()), 0);
        let mut active = core.queue.pop_front().expect("propose op");
        active.req_id = Some(req_id);
        core.active = Some(active);
        core.on_session_event(
            Event::Completed {
                request_id: req_id,
                reply: Reply::Ok {
                    body: bytes::Bytes::from(payload),
                },
            },
            req_id,
        );
        let done = core.completions.pop_front().expect("propose completion");
        assert_eq!(done.op_id, id);
        match (done.outcome, expected) {
            (CnodeOutcome::Proposed(ep), Some(want)) => assert_eq!(ep, want),
            (CnodeOutcome::Error(CnodeClientError::Proto(_)), None) => {}
            (got, want) => panic!("unexpected propose outcome {got:?} for {want:?}"),
        }
    }
}
