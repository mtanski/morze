use capnp::message::Builder;
use capnp::serialize;
use morzedb_proto::morzedb_rpc_capnp::{rpc_request, rpc_response};
use morzedb_proto::{
    decode_request, decode_response, encode_request, encode_response, ErrorCode, KvPair,
    OutboxEntry, ProtoError, RpcErrorPayload, RpcRequest, RpcResponse, SavepointOp, ShardRouteInfo,
    SqlRow, SqlValue, MAX_FRAME_BYTES, MAX_OUTBOX_BATCH, MAX_PARAMS, MAX_SQL_BYTES,
};

struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        z ^ (z >> 31)
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        if bound == 0 {
            0
        } else {
            (self.next_u64() as usize) % bound
        }
    }
}

fn sample_requests() -> Vec<RpcRequest> {
    vec![
        RpcRequest::Exec {
            shard_id: 1,
            route_epoch: 10,
            request_id: 100,
            sql: "INSERT INTO t VALUES (?, ?, ?, ?, ?)".to_string(),
            params: vec![
                SqlValue::Null,
                SqlValue::Int(-42),
                SqlValue::Real(3.5),
                SqlValue::Text("hello".to_string()),
                SqlValue::Blob(vec![0, 1, 2, 255]),
            ],
        },
        RpcRequest::Query {
            shard_id: 2,
            route_epoch: 11,
            sql: "SELECT * FROM t WHERE id > ?".to_string(),
            params: vec![SqlValue::Int(7)],
            limit: 500,
            cursor: vec![0xaa, 0xbb],
        },
        RpcRequest::TxBegin {
            shard_id: 3,
            route_epoch: 12,
            ttl_ms: 5_000,
        },
        RpcRequest::TxStep {
            shard_id: 3,
            tx_id: 99,
            sql: "UPDATE t SET v = ?".to_string(),
            params: vec![SqlValue::Text("world".to_string())],
            savepoint_op: SavepointOp::Begin("sp1".to_string()),
        },
        RpcRequest::TxCommit {
            shard_id: 3,
            tx_id: 99,
            request_id: 101,
        },
        RpcRequest::TxRollback {
            shard_id: 3,
            tx_id: 99,
        },
        RpcRequest::Ddl {
            group_name: "default".to_string(),
            ddl_sql: "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)".to_string(),
            request_id: 102,
        },
        RpcRequest::Split {
            shard_id: 4,
            split_key: vec![0x10, 0x20, 0x30],
            request_id: 103,
        },
        RpcRequest::Compact {
            shard_id: 5,
            cf_id: Some(2),
            force_rewrite_clamped: true,
        },
        RpcRequest::ScanRange {
            shard_id: 6,
            route_epoch: 13,
            cf_id: 1,
            low_key: vec![0x00],
            high_key: vec![0xff],
            limit: 256,
        },
        RpcRequest::SkipScanPrefixes {
            shard_id: 7,
            route_epoch: 14,
            cf_id: 1,
            prefix_len: 8,
            start_key: vec![0x01, 0x02],
            limit: 128,
        },
        RpcRequest::OutboxApply {
            target_shard_id: 8,
            source_shard_id: 9,
            entries: vec![OutboxEntry {
                outbox_seq: 44,
                op_kind: "ref_delta".to_string(),
                target_hash: vec![0xde, 0xad, 0xbe, 0xef],
                delta: -1,
            }],
        },
        RpcRequest::TempPin {
            target_hash: vec![0x11, 0x22, 0x33],
            ttl_ms: 10_000,
            request_id: 104,
        },
        RpcRequest::SyncRoutes {
            since_route_epoch: 42,
            limit: 100,
        },
        RpcRequest::Health,
    ]
}

fn sample_responses() -> Vec<RpcResponse> {
    vec![
        RpcResponse::Error(RpcErrorPayload {
            code: ErrorCode::StaleEpoch,
            message: "stale epoch".to_string(),
            latest_route_epoch: 55,
            owner_node_id: 2,
            owner_addr: "127.0.0.1:9000".to_string(),
        }),
        RpcResponse::Exec {
            rows_affected: 3,
            last_insert_rowid: 42,
        },
        RpcResponse::Query {
            columns: vec!["id".to_string(), "val".to_string()],
            rows: vec![SqlRow {
                values: vec![SqlValue::Int(1), SqlValue::Text("a".to_string())],
            }],
            next_cursor: vec![0x01, 0x02],
            has_more: true,
        },
        RpcResponse::TxBegin {
            tx_id: 77,
            expires_at_ms: 123_456,
        },
        RpcResponse::TxStep {
            rows_affected: 1,
            columns: vec!["c".to_string()],
            rows: vec![SqlRow {
                values: vec![SqlValue::Blob(vec![9, 8, 7])],
            }],
        },
        RpcResponse::TxCommit { committed_seq: 888 },
        RpcResponse::TxRollback,
        RpcResponse::Ddl { schema_version: 5 },
        RpcResponse::Split {
            left_shard_id: 10,
            right_shard_id: 11,
            route_epoch: 20,
        },
        RpcResponse::Compact {
            files_compacted: 4,
            bytes_rewritten: 65_536,
        },
        RpcResponse::ScanRange {
            pairs: vec![KvPair {
                key: vec![1, 2],
                val: vec![3, 4],
            }],
            has_more: false,
        },
        RpcResponse::SkipScanPrefixes {
            prefixes: vec![vec![0xaa], vec![0xbb]],
            has_more: true,
        },
        RpcResponse::OutboxApply {
            applied_count: 1,
            last_seq: 44,
        },
        RpcResponse::TempPin {
            expires_at_ms: 999_999,
        },
        RpcResponse::SyncRoutes {
            routes: vec![ShardRouteInfo {
                shard_id: 1,
                group_id: 2,
                low_key: vec![0],
                high_key: vec![255],
                owner_node_id: 3,
                owner_addr: "10.0.0.1:7000".to_string(),
                host_lease_epoch: 4,
                route_epoch: 5,
                size_bytes: 1024,
                state: "active".to_string(),
            }],
            latest_route_epoch: 5,
            has_more: false,
        },
        RpcResponse::Health {
            node_id: 7,
            shard_count: 16,
            uptime_ms: 42_000,
            status: "ok".to_string(),
        },
    ]
}

#[test]
fn round_trip_all_requests_and_responses() {
    let reqs = sample_requests();
    assert_eq!(reqs.len(), 15);
    for req in reqs {
        let encoded = encode_request(&req).expect("encode request");
        let decoded = decode_request(&encoded).expect("decode request");
        assert_eq!(decoded, req);
    }

    let compact_none = RpcRequest::Compact {
        shard_id: 5,
        cf_id: None,
        force_rewrite_clamped: false,
    };
    let encoded = encode_request(&compact_none).expect("encode compact none");
    assert_eq!(decode_request(&encoded).expect("decode"), compact_none);

    for sp in [
        SavepointOp::None,
        SavepointOp::Begin("a".to_string()),
        SavepointOp::Release("a".to_string()),
        SavepointOp::RollbackTo("a".to_string()),
    ] {
        let req = RpcRequest::TxStep {
            shard_id: 1,
            tx_id: 2,
            sql: "SELECT 1".to_string(),
            params: vec![],
            savepoint_op: sp,
        };
        let encoded = encode_request(&req).expect("encode tx_step");
        assert_eq!(decode_request(&encoded).expect("decode"), req);
    }

    let resps = sample_responses();
    assert_eq!(resps.len(), 16);
    for resp in resps {
        let encoded = encode_response(&resp).expect("encode response");
        let decoded = decode_response(&encoded).expect("decode response");
        assert_eq!(decoded, resp);
    }
}

#[test]
fn cap_violation_negative_tests() {
    // > MAX_PARAMS on encode
    let req = RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 1,
        request_id: 1,
        sql: "SELECT 1".to_string(),
        params: vec![SqlValue::Null; MAX_PARAMS + 1],
    };
    assert!(matches!(
        encode_request(&req),
        Err(ProtoError::LimitExceeded { .. })
    ));

    // > MAX_PARAMS on decode (crafted raw capnp frame)
    let mut msg = Builder::new_default();
    let mut b = msg.init_root::<rpc_request::Builder<'_>>().init_exec();
    b.set_sql("SELECT 1");
    let _ = b.init_params((MAX_PARAMS + 1) as u32);
    let raw = serialize::write_message_to_words(&msg);
    let bytes: Vec<u8> = raw.iter().flat_map(|w| w.to_le_bytes()).collect();
    assert!(matches!(
        decode_request(&bytes),
        Err(ProtoError::LimitExceeded { .. })
    ));

    // > MAX_SQL_BYTES
    let req = RpcRequest::Exec {
        shard_id: 1,
        route_epoch: 1,
        request_id: 1,
        sql: "a".repeat(MAX_SQL_BYTES + 1),
        params: vec![],
    };
    assert!(matches!(
        encode_request(&req),
        Err(ProtoError::LimitExceeded { .. })
    ));

    // > MAX_OUTBOX_BATCH
    let req = RpcRequest::OutboxApply {
        target_shard_id: 1,
        source_shard_id: 2,
        entries: (0..MAX_OUTBOX_BATCH + 1)
            .map(|i| OutboxEntry {
                outbox_seq: i as u64,
                op_kind: "d".to_string(),
                target_hash: vec![1],
                delta: 1,
            })
            .collect(),
    };
    assert!(matches!(
        encode_request(&req),
        Err(ProtoError::LimitExceeded { .. })
    ));

    // > MAX_FRAME_BYTES
    let huge = vec![0u8; MAX_FRAME_BYTES + 8];
    assert!(matches!(
        decode_request(&huge),
        Err(ProtoError::FrameTooLarge { .. })
    ));
    assert!(matches!(
        decode_response(&huge),
        Err(ProtoError::FrameTooLarge { .. })
    ));

    // Invalid union discriminant on request
    let mut bad_req = encode_request(&RpcRequest::Health).expect("encode health");
    // Single-segment frame layout: [0..8] segment table, [8..16] root pointer, [16..24] root data word 0 (discriminant).
    bad_req[16] = 0xff;
    bad_req[17] = 0xff;
    assert!(matches!(
        decode_request(&bad_req),
        Err(ProtoError::NotInSchema(_))
    ));

    // Invalid enum tag on RpcError.code
    let mut msg = Builder::new_default();
    let mut err_b = msg.init_root::<rpc_response::Builder<'_>>().init_error();
    err_b.set_message("bad");
    let words = serialize::write_message_to_words(&msg);
    // Corrupt error struct's first data word (code enum) to out-of-range tag.
    let raw: Vec<u8> = words.iter().flat_map(|w| w.to_le_bytes()).collect();
    // Flip bytes inside the error payload area to exercise NotInSchema or Capnp error.
    let mut saw_err = false;
    for offset in 8..raw.len().saturating_sub(2) {
        let mut copy = raw.clone();
        copy[offset] = 0x7f;
        copy[offset + 1] = 0x7f;
        if let Err(ProtoError::NotInSchema(_)) = decode_response(&copy) {
            saw_err = true;
            break;
        }
    }
    assert!(saw_err, "expected at least one invalid tag to yield NotInSchema");
}

#[test]
fn round_trip_large_3mib_frame() {
    let payload = vec![0x5au8; 3 * 1024 * 1024];
    let req = RpcRequest::Exec {
        shard_id: 7,
        route_epoch: 12,
        request_id: 99,
        sql: "INSERT INTO blobs (data) VALUES (?)".to_string(),
        params: vec![SqlValue::Blob(payload)],
    };
    let encoded = encode_request(&req).expect("encode 3 MiB request");
    assert!(encoded.len() > 3 * 1024 * 1024);
    assert!(encoded.len() <= MAX_FRAME_BYTES);
    let decoded = decode_request(&encoded).expect("decode 3 MiB request");
    assert_eq!(decoded, req);
}

#[test]
fn deterministic_adversarial_wire_fuzz() {
    let mut rng = SplitMix64(0xdead_beef_cafe_babe);
    let seed_reqs: Vec<Vec<u8>> = sample_requests()
        .iter()
        .map(|r| encode_request(r).expect("seed req"))
        .collect();
    let seed_resps: Vec<Vec<u8>> = sample_responses()
        .iter()
        .map(|r| encode_response(r).expect("seed resp"))
        .collect();

    for i in 0..2_000 {
        let buf = match i % 5 {
            // Truncated valid frame
            0 => {
                let src = if i % 2 == 0 {
                    &seed_reqs[rng.next_usize(seed_reqs.len())]
                } else {
                    &seed_resps[rng.next_usize(seed_resps.len())]
                };
                let cut = rng.next_usize(src.len().saturating_add(1));
                src[..cut].to_vec()
            }
            // Bit-flipped valid frame
            1 => {
                let mut v = if i % 2 == 0 {
                    seed_reqs[rng.next_usize(seed_reqs.len())].clone()
                } else {
                    seed_resps[rng.next_usize(seed_resps.len())].clone()
                };
                if !v.is_empty() {
                    let flips = 1 + rng.next_usize(4);
                    for _ in 0..flips {
                        let pos = rng.next_usize(v.len());
                        let bit = 1u8 << (rng.next_usize(8));
                        v[pos] ^= bit;
                    }
                }
                v
            }
            // Random bytes
            2 => {
                let len = rng.next_usize(512);
                let mut v = vec![0u8; len];
                for chunk in v.chunks_mut(8) {
                    let r = rng.next_u64().to_le_bytes();
                    let n = chunk.len();
                    chunk.copy_from_slice(&r[..n]);
                }
                v
            }
            // Segment header claiming huge lengths
            3 => {
                let mut v = vec![0u8; 32];
                let segs = (rng.next_u64() as u32) | 0x8000_0000;
                let seg0 = (rng.next_u64() as u32) | 0x4000_0000;
                v[0..4].copy_from_slice(&segs.to_le_bytes());
                v[4..8].copy_from_slice(&seg0.to_le_bytes());
                v
            }
            // Valid frame with trailing garbage bytes
            _ => {
                let mut v = if i % 2 == 0 {
                    seed_reqs[rng.next_usize(seed_reqs.len())].clone()
                } else {
                    seed_resps[rng.next_usize(seed_resps.len())].clone()
                };
                v.extend_from_slice(&[0xaa, 0xbb, 0xcc, 0xdd, 0, 0, 0, 0]);
                v
            }
        };

        let _ = decode_request(&buf);
        let _ = decode_response(&buf);
    }
}
