use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use morze_lsm::{CursorStep, LsmConfig, LsmEngine};
use morzedb_turso_lsm::{
    decode_batch, decode_batch_ref, encode_batch, replay_frames_into_lsm,
    replay_frames_into_lsm_full, replay_frames_into_lsm_state, replay_frames_into_lsm_with_dedupe,
    DedupeEntry, InMemoryChunkStore, InMemoryWalSink, MorzeRowEngine, TableBinding, WalBatch,
    WalError, WalOp, WalOpRef, FLAG_DDL_BARRIER, FLAG_HAS_OUTBOX_ROWS, MAX_KEY_LEN, MAX_OP_COUNT,
    MAX_VAL_LEN, MDBC_MAGIC, MDBC_VERSION, RESP_DDL, RESP_EXEC, RESP_EXEC_BATCH, RESP_TX_COMMIT,
};
use turso_core::types::IOResult;
use turso_core::RowStorageEngine;

#[derive(Clone, Copy)]
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_usize(&mut self, max: usize) -> usize {
        (self.next_u64() as usize) % max
    }
}

fn frame_with_crc(mut body: Vec<u8>) -> Vec<u8> {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&body);
    body.extend_from_slice(&hasher.finalize().to_le_bytes());
    body
}

fn header_v2(
    flags: u16,
    client_instance_id: u64,
    request_id: u64,
    tx_seq: u64,
    rows_affected: u64,
    op_count: u32,
) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&MDBC_MAGIC);
    body.extend_from_slice(&MDBC_VERSION.to_le_bytes());
    body.extend_from_slice(&flags.to_le_bytes());
    body.extend_from_slice(&client_instance_id.to_le_bytes());
    body.extend_from_slice(&request_id.to_le_bytes());
    body.extend_from_slice(&tx_seq.to_le_bytes());
    body.extend_from_slice(&rows_affected.to_le_bytes());
    body.extend_from_slice(&op_count.to_le_bytes());
    body
}

#[test]
fn wal_round_trip_and_zero_copy_ref() {
    for &response_kind in &[RESP_EXEC, RESP_EXEC_BATCH, RESP_TX_COMMIT, RESP_DDL] {
        let batch = WalBatch {
            flags: FLAG_HAS_OUTBOX_ROWS | FLAG_DDL_BARRIER,
            response_kind,
            client_instance_id: 0x1122_3344_5566_7788,
            request_id: 9001,
            tx_seq: 42,
            rows_affected: 3,
            ops: vec![
                WalOp::Put {
                    cf_id: 0,
                    key: b"alpha".to_vec(),
                    val: b"111".to_vec(),
                },
                WalOp::Delete {
                    cf_id: 2,
                    key: b"beta".to_vec(),
                },
                WalOp::DropCf { cf_id: 7 },
                WalOp::ClearPrefix {
                    cf_id: 0,
                    prefix: vec![0x00, 0x02],
                },
            ],
        };
        let encoded = encode_batch(&batch).expect("encode");
        let borrowed = decode_batch_ref(&encoded).expect("decode_ref");
        assert_eq!(borrowed.flags, batch.flags);
        assert_eq!(borrowed.response_kind, response_kind);
        assert_eq!(borrowed.client_instance_id, 0x1122_3344_5566_7788);
        assert_eq!(borrowed.request_id, 9001);
        assert_eq!(borrowed.tx_seq, 42);
        assert_eq!(borrowed.rows_affected, 3);
        assert_eq!(
            borrowed.ops[0],
            WalOpRef::Put {
                cf_id: 0,
                key: b"alpha",
                val: b"111",
            }
        );
        assert_eq!(
            borrowed.ops[3],
            WalOpRef::ClearPrefix {
                cf_id: 0,
                prefix: &[0x00, 0x02],
            }
        );
        let decoded = decode_batch(&encoded).expect("decode");
        assert_eq!(decoded, batch);
    }

    let bad = WalBatch {
        flags: 0,
        response_kind: 99,
        client_instance_id: 1,
        request_id: 1,
        tx_seq: 1,
        rows_affected: 0,
        ops: vec![],
    };
    assert_eq!(encode_batch(&bad), Err(WalError::InvalidResponseKind(99)));
    let bad_frame = frame_with_crc(header_v2(99u16 << 8, 1, 1, 1, 0, 0));
    assert_eq!(
        decode_batch(&bad_frame),
        Err(WalError::InvalidResponseKind(99))
    );
}

#[test]
fn wal_rejects_v1_and_oversized_and_trailing_before_alloc() {
    let mut v1_body = Vec::new();
    v1_body.extend_from_slice(&MDBC_MAGIC);
    v1_body.extend_from_slice(&1u16.to_le_bytes());
    v1_body.extend_from_slice(&0u16.to_le_bytes());
    v1_body.extend_from_slice(&0u64.to_le_bytes());
    v1_body.extend_from_slice(&0u64.to_le_bytes());
    v1_body.extend_from_slice(&1u64.to_le_bytes());
    v1_body.extend_from_slice(&0u64.to_le_bytes());
    v1_body.extend_from_slice(&0u32.to_le_bytes());
    assert_eq!(
        decode_batch_ref(&frame_with_crc(v1_body)),
        Err(WalError::UnsupportedVersion(1))
    );

    let frame = frame_with_crc(header_v2(0, 1, 1, 1, 0, MAX_OP_COUNT + 1));
    assert_eq!(
        decode_batch(&frame),
        Err(WalError::TooManyOps(MAX_OP_COUNT + 1))
    );

    let mut body = header_v2(0, 1, 1, 1, 0, 1);
    body.extend_from_slice(&0u32.to_le_bytes());
    body.push(1u8);
    body.extend_from_slice(&(MAX_KEY_LEN + 1).to_le_bytes());
    assert_eq!(
        decode_batch(&frame_with_crc(body)),
        Err(WalError::KeyTooLarge(MAX_KEY_LEN + 1))
    );

    let mut body = header_v2(0, 1, 1, 1, 0, 1);
    body.extend_from_slice(&0u32.to_le_bytes());
    body.push(1u8);
    body.extend_from_slice(&1u32.to_le_bytes());
    body.push(b'k');
    body.extend_from_slice(&(MAX_VAL_LEN + 1).to_le_bytes());
    assert_eq!(
        decode_batch(&frame_with_crc(body)),
        Err(WalError::ValTooLarge(MAX_VAL_LEN + 1))
    );

    let mut body = header_v2(0, 1, 1, 1, 0, 1);
    body.extend_from_slice(&0u32.to_le_bytes());
    body.push(4u8); // ClearPrefix
    body.extend_from_slice(&(MAX_KEY_LEN + 1).to_le_bytes());
    assert_eq!(
        decode_batch(&frame_with_crc(body)),
        Err(WalError::KeyTooLarge(MAX_KEY_LEN + 1))
    );

    let mut body = header_v2(0, 1, 1, 1, 0, 0);
    body.push(0x99);
    assert_eq!(
        decode_batch(&frame_with_crc(body)),
        Err(WalError::TrailingBytes(1))
    );
}

#[test]
fn wal_fuzz_decode_ref_never_panics() {
    let mut rng = Rng(0xDEAD_BEEF_CAFE_0123);
    for i in 0..2_000 {
        let len = rng.next_usize(128);
        let frame = match i % 2 {
            0 => (0..len).map(|_| rng.next_u64() as u8).collect::<Vec<_>>(),
            _ => {
                let mut body = header_v2(
                    (rng.next_u64() & 0x0FFF) as u16,
                    rng.next_u64(),
                    rng.next_u64(),
                    rng.next_u64(),
                    rng.next_u64(),
                    rng.next_usize(4) as u32,
                );
                for _ in 0..len {
                    body.push(rng.next_u64() as u8);
                }
                frame_with_crc(body)
            }
        };
        let _ = decode_batch_ref(&frame);
    }
}

#[test]
fn wal_replay_skips_checkpoint_rehydrates_dedupe_and_clear_prefix() {
    let f1 = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_EXEC,
        client_instance_id: 100,
        request_id: 10,
        tx_seq: 1,
        rows_affected: 1,
        ops: vec![WalOp::Put {
            cf_id: 0,
            key: b"old".to_vec(),
            val: b"skip".to_vec(),
        }],
    })
    .unwrap();
    let f2 = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_EXEC_BATCH,
        client_instance_id: 200,
        request_id: 20,
        tx_seq: 2,
        rows_affected: 5,
        ops: vec![WalOp::Put {
            cf_id: 0,
            key: b"t1/a".to_vec(),
            val: b"v1".to_vec(),
        }],
    })
    .unwrap();
    let f3 = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_TX_COMMIT,
        client_instance_id: 300,
        request_id: 30,
        tx_seq: 3,
        rows_affected: 1,
        ops: vec![
            WalOp::ClearPrefix {
                cf_id: 0,
                prefix: b"t1/".to_vec(),
            },
            WalOp::Put {
                cf_id: 0,
                key: b"t1/b".to_vec(),
                val: b"v2".to_vec(),
            },
        ],
    })
    .unwrap();

    let mut engine = LsmEngine::new(LsmConfig::default());
    let (summary, dedupe, _bytes, cleared) =
        replay_frames_into_lsm_full(&mut engine, &[&f1, &f2, &f3], 1, false).unwrap();
    assert_eq!(summary.frames_skipped_checkpoint, 1);
    assert_eq!(summary.frames_replayed, 2);
    assert_eq!(dedupe.len(), 2);
    assert!(cleared[&0][&b"t1/".to_vec()].contains(&b"t1/b".to_vec()));
    assert!(!cleared[&0][&b"t1/".to_vec()].contains(&b"t1/a".to_vec()));

    let truncated_tail = &f3[..f3.len() - 3];
    let mut engine = LsmEngine::new(LsmConfig::default());
    assert!(replay_frames_into_lsm(&mut engine, &[&f1, &f2, truncated_tail], 1, false).is_err());

    let mut engine = LsmEngine::new(LsmConfig::default());
    let (summary, dedupe) =
        replay_frames_into_lsm_with_dedupe(&mut engine, &[&f1, &f2, truncated_tail], 1, true)
            .unwrap();
    assert_eq!(summary.frames_skipped_checkpoint, 1);
    assert_eq!(summary.frames_replayed, 1);
    assert!(summary.truncated_tail_ignored);
    assert_eq!(
        dedupe,
        vec![DedupeEntry {
            client_instance_id: 200,
            request_id: 20,
            tx_seq: 2,
            rows_affected: 5,
            response_kind: RESP_EXEC_BATCH,
        }]
    );

    let mut cur = engine.cursor_cf(0);
    assert_eq!(
        cur.first().unwrap(),
        CursorStep::Ready(Some((b"t1/a".to_vec(), b"v1".to_vec())))
    );
    assert_eq!(cur.next().unwrap(), CursorStep::Ready(None));
}

#[test]
fn wal_replay_preserves_distinct_client_instance_ids_with_same_request_id() {
    let f_client_a = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_EXEC,
        client_instance_id: 111,
        request_id: 42,
        tx_seq: 1,
        rows_affected: 1,
        ops: vec![WalOp::Put {
            cf_id: 0,
            key: b"ka".to_vec(),
            val: b"va".to_vec(),
        }],
    })
    .unwrap();
    let f_client_b = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_TX_COMMIT,
        client_instance_id: 222,
        request_id: 42,
        tx_seq: 2,
        rows_affected: 3,
        ops: vec![WalOp::Put {
            cf_id: 0,
            key: b"kb".to_vec(),
            val: b"vb".to_vec(),
        }],
    })
    .unwrap();

    assert_eq!(decode_batch_ref(&f_client_a).unwrap().client_instance_id, 111);
    assert_eq!(decode_batch(&f_client_b).unwrap().client_instance_id, 222);

    let mut engine = LsmEngine::new(LsmConfig::default());
    let (summary, dedupe) =
        replay_frames_into_lsm_with_dedupe(&mut engine, &[&f_client_a, &f_client_b], 0, false)
            .unwrap();
    assert_eq!(summary.frames_replayed, 2);
    assert_eq!(
        dedupe,
        vec![
            DedupeEntry {
                client_instance_id: 111,
                request_id: 42,
                tx_seq: 1,
                rows_affected: 1,
                response_kind: RESP_EXEC,
            },
            DedupeEntry {
                client_instance_id: 222,
                request_id: 42,
                tx_seq: 2,
                rows_affected: 3,
                response_kind: RESP_TX_COMMIT,
            },
        ]
    );
}

#[test]
fn incremental_wal_replay_preserves_clear_prefix_and_drop_cf_state() {
    let binding = TableBinding::default_for_root_page(2, false, true).unwrap();
    let prefix = binding.full_prefix();
    let mut k_old = prefix.clone();
    k_old.extend_from_slice(b"old");
    let mut k_new = prefix.clone();
    k_new.extend_from_slice(b"new");

    let f1 = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_EXEC,
        client_instance_id: 1,
        request_id: 1,
        tx_seq: 1,
        rows_affected: 2,
        ops: vec![
            WalOp::Put {
                cf_id: 0,
                key: k_old.clone(),
                val: b"v_old".to_vec(),
            },
            WalOp::ClearPrefix {
                cf_id: 0,
                prefix: prefix.clone(),
            },
            WalOp::Put {
                cf_id: 5,
                key: b"t5/old".to_vec(),
                val: b"v5_old".to_vec(),
            },
            WalOp::ClearPrefix {
                cf_id: 5,
                prefix: b"t5/".to_vec(),
            },
        ],
    })
    .unwrap();

    let f2 = encode_batch(&WalBatch {
        flags: 0,
        response_kind: RESP_EXEC,
        client_instance_id: 1,
        request_id: 2,
        tx_seq: 2,
        rows_affected: 2,
        ops: vec![
            // Re-insert under prefix cleared in call 1; must become visible.
            WalOp::Put {
                cf_id: 0,
                key: k_new.clone(),
                val: b"v_new".to_vec(),
            },
            // Drop CF 5; stale cleared_prefixes and memtable byte counters must vanish.
            WalOp::DropCf { cf_id: 5 },
        ],
    })
    .unwrap();

    // Direct 2-call replay checks exact cleared_prefixes and cf_bytes state transitions.
    let mut lsm = LsmEngine::new(LsmConfig::default());
    let mut cf_bytes: BTreeMap<u32, usize> = BTreeMap::new();
    let mut cleared: BTreeMap<u32, BTreeMap<Vec<u8>, BTreeSet<Vec<u8>>>> = BTreeMap::new();
    let (s1, _) =
        replay_frames_into_lsm_state(&mut lsm, &[&f1], 0, false, &mut cf_bytes, &mut cleared)
            .unwrap();
    assert_eq!(s1.frames_replayed, 1);
    assert!(cf_bytes.contains_key(&5));
    assert!(cleared.contains_key(&5));

    let (s2, _) =
        replay_frames_into_lsm_state(&mut lsm, &[&f2], 1, false, &mut cf_bytes, &mut cleared)
            .unwrap();
    assert_eq!(s2.frames_replayed, 1);
    assert!(cleared[&0][&prefix].contains(&k_new));
    assert!(!cleared[&0][&prefix].contains(&k_old));
    assert!(!cleared.contains_key(&5));
    assert!(!cf_bytes.contains_key(&5));

    // Also verify end-to-end through MorzeRowEngine::replay_wal_with_dedupe.
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store, wal);
    engine.register_binding(2, binding);
    assert_eq!(engine.replay_wal_with_dedupe(&[&f1], 0, false).unwrap().0.frames_replayed, 1);
    assert_eq!(engine.replay_wal_with_dedupe(&[&f2], 1, false).unwrap().0.frames_replayed, 1);

    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    assert!(matches!(cur.rewind().unwrap(), IOResult::Done(())));
    let payload = match cur.record().unwrap() {
        IOResult::Done(Some(r)) => r.get_payload().to_vec(),
        other => panic!("expected Done(Some(rec)), got {other:?}"),
    };
    assert_eq!(payload, b"v_new");
    assert!(matches!(cur.next().unwrap(), IOResult::Done(())));
    assert!(matches!(cur.record().unwrap(), IOResult::Done(None)));
}
