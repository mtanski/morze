use morze_lsm::{CursorStep, LsmConfig, LsmEngine};
use morzedb_turso_lsm::{
    decode_batch, encode_batch, replay_frames_into_lsm, WalBatch, WalError, WalOp,
    FLAG_DDL_BARRIER, FLAG_HAS_OUTBOX_ROWS, MAX_KEY_LEN, MAX_OP_COUNT, MAX_VAL_LEN, MDBC_MAGIC,
    MDBC_VERSION,
};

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

#[test]
fn wal_round_trip() {
    let batch = WalBatch {
        flags: FLAG_HAS_OUTBOX_ROWS | FLAG_DDL_BARRIER,
        tx_seq: 42,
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
        ],
    };
    let encoded = encode_batch(&batch).expect("encode");
    let decoded = decode_batch(&encoded).expect("decode");
    assert_eq!(decoded, batch);
}

#[test]
fn wal_rejects_oversized_and_trailing_before_alloc() {
    // Huge op_count with valid CRC must fail without OOM.
    let mut body = Vec::new();
    body.extend_from_slice(&MDBC_MAGIC);
    body.extend_from_slice(&MDBC_VERSION.to_le_bytes());
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes());
    body.extend_from_slice(&(MAX_OP_COUNT + 1).to_le_bytes());
    let frame = frame_with_crc(body);
    assert_eq!(
        decode_batch(&frame),
        Err(WalError::TooManyOps(MAX_OP_COUNT + 1))
    );

    // Oversized key length.
    let mut body = Vec::new();
    body.extend_from_slice(&MDBC_MAGIC);
    body.extend_from_slice(&MDBC_VERSION.to_le_bytes());
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes());
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body.push(1u8); // Put
    body.extend_from_slice(&(MAX_KEY_LEN + 1).to_le_bytes());
    let frame = frame_with_crc(body);
    assert_eq!(
        decode_batch(&frame),
        Err(WalError::KeyTooLarge(MAX_KEY_LEN + 1))
    );

    // Oversized value length.
    let mut body = Vec::new();
    body.extend_from_slice(&MDBC_MAGIC);
    body.extend_from_slice(&MDBC_VERSION.to_le_bytes());
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes());
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body.push(1u8); // Put
    body.extend_from_slice(&1u32.to_le_bytes());
    body.push(b'k');
    body.extend_from_slice(&(MAX_VAL_LEN + 1).to_le_bytes());
    let frame = frame_with_crc(body);
    assert_eq!(
        decode_batch(&frame),
        Err(WalError::ValTooLarge(MAX_VAL_LEN + 1))
    );

    // Trailing garbage byte inside CRC envelope.
    let mut body = Vec::new();
    body.extend_from_slice(&MDBC_MAGIC);
    body.extend_from_slice(&MDBC_VERSION.to_le_bytes());
    body.extend_from_slice(&0u16.to_le_bytes());
    body.extend_from_slice(&1u64.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body.push(0xAA);
    let frame = frame_with_crc(body);
    assert_eq!(decode_batch(&frame), Err(WalError::TrailingBytes(1)));
}

#[test]
fn wal_decode_fuzz_10k_no_panics() {
    let mut rng = Rng(0x1234_5678_9ABC_DEF0);
    let seed_batch = WalBatch {
        flags: 0,
        tx_seq: 9,
        ops: vec![
            WalOp::Put {
                cf_id: 1,
                key: b"hello".to_vec(),
                val: b"world".to_vec(),
            },
            WalOp::Delete {
                cf_id: 1,
                key: b"bye".to_vec(),
            },
            WalOp::DropCf { cf_id: 3 },
        ],
    };
    let valid = encode_batch(&seed_batch).expect("encode");

    for _ in 0..10_000usize {
        let frame = match rng.next_usize(4) {
            0 => {
                // Random garbage bytes.
                let len = rng.next_usize(96);
                let mut buf = vec![0u8; len];
                for b in &mut buf {
                    *b = rng.next_u64() as u8;
                }
                buf
            }
            1 => {
                // Truncated valid frame.
                let cut = rng.next_usize(valid.len());
                valid[..cut].to_vec()
            }
            2 => {
                // Mutated valid frame.
                let mut buf = valid.clone();
                let flips = 1 + rng.next_usize(4);
                for _ in 0..flips {
                    let i = rng.next_usize(buf.len());
                    buf[i] ^= 1u8 << rng.next_usize(8);
                }
                buf
            }
            _ => {
                // Random header with valid CRC.
                let mut body = Vec::new();
                body.extend_from_slice(&MDBC_MAGIC);
                body.extend_from_slice(&MDBC_VERSION.to_le_bytes());
                let extra = rng.next_usize(40);
                for _ in 0..extra {
                    body.push(rng.next_u64() as u8);
                }
                frame_with_crc(body)
            }
        };
        let _ = decode_batch(&frame);
    }
}

#[test]
fn wal_replay_skips_checkpoint_and_ignores_truncated_tail() {
    let f1 = encode_batch(&WalBatch {
        flags: 0,
        tx_seq: 1,
        ops: vec![WalOp::Put {
            cf_id: 0,
            key: b"old".to_vec(),
            val: b"skip".to_vec(),
        }],
    })
    .unwrap();
    let f2 = encode_batch(&WalBatch {
        flags: 0,
        tx_seq: 2,
        ops: vec![WalOp::Put {
            cf_id: 0,
            key: b"k1".to_vec(),
            val: b"v1".to_vec(),
        }],
    })
    .unwrap();
    let f3 = encode_batch(&WalBatch {
        flags: 0,
        tx_seq: 3,
        ops: vec![WalOp::Put {
            cf_id: 0,
            key: b"k2".to_vec(),
            val: b"v2".to_vec(),
        }],
    })
    .unwrap();
    let truncated_tail = &f3[..f3.len() - 3];

    let mut engine = LsmEngine::new(LsmConfig::default());
    let frames: Vec<&[u8]> = vec![&f1, &f2, truncated_tail];

    // Strict mode rejects corrupt tail.
    assert!(replay_frames_into_lsm(&mut engine, &frames, 1, false).is_err());

    // Recovery mode ignores single truncated tail frame.
    let mut engine = LsmEngine::new(LsmConfig::default());
    let summary = replay_frames_into_lsm(&mut engine, &frames, 1, true).unwrap();
    assert_eq!(summary.frames_skipped_checkpoint, 1);
    assert_eq!(summary.frames_replayed, 1);
    assert_eq!(summary.ops_applied, 1);
    assert_eq!(summary.last_tx_seq, 2);
    assert!(summary.truncated_tail_ignored);

    let mut cur = engine.cursor_cf(0);
    assert_eq!(
        cur.first().unwrap(),
        CursorStep::Ready(Some((b"k1".to_vec(), b"v1".to_vec())))
    );
    assert_eq!(cur.next().unwrap(), CursorStep::Ready(None));
}

#[test]
fn wal_replay_drop_cf_and_rejects_middle_corrupt_frame() {
    let f1 = encode_batch(&WalBatch {
        flags: 0,
        tx_seq: 1,
        ops: vec![
            WalOp::Put {
                cf_id: 2,
                key: b"a".to_vec(),
                val: b"1".to_vec(),
            },
            WalOp::Put {
                cf_id: 3,
                key: b"b".to_vec(),
                val: b"2".to_vec(),
            },
        ],
    })
    .unwrap();
    let f2 = encode_batch(&WalBatch {
        flags: 0,
        tx_seq: 2,
        ops: vec![WalOp::DropCf { cf_id: 2 }],
    })
    .unwrap();
    let f3 = encode_batch(&WalBatch {
        flags: 0,
        tx_seq: 3,
        ops: vec![WalOp::Put {
            cf_id: 3,
            key: b"c".to_vec(),
            val: b"3".to_vec(),
        }],
    })
    .unwrap();

    // DropCf removes CF 2 while preserving CF 3.
    let mut engine = LsmEngine::new(LsmConfig::default());
    let summary = replay_frames_into_lsm(&mut engine, &[&f1, &f2, &f3], 0, false).unwrap();
    assert_eq!(summary.frames_replayed, 3);
    assert_eq!(summary.last_tx_seq, 3);
    assert_eq!(
        engine.cursor_cf(2).first().unwrap(),
        CursorStep::Ready(None)
    );
    assert_eq!(
        engine.cursor_cf(3).first().unwrap(),
        CursorStep::Ready(Some((b"b".to_vec(), b"2".to_vec())))
    );

    // Corrupt frame in the middle of the stream must fail even when
    // tolerate_corrupt_tail is true.
    let corrupt_mid = &f2[..f2.len() - 2];
    let mut engine = LsmEngine::new(LsmConfig::default());
    assert!(replay_frames_into_lsm(&mut engine, &[&f1, corrupt_mid, &f3], 0, true).is_err());
}
