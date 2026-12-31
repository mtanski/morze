use morze_lsm::column_codec::{
    decode_column, decode_column_value, dense_index, encode_column, is_present, null_bitmap_len,
    BytesEncoding, ColumnType, ColumnValue, FloatEncoding, IntEncoding, NullMode,
    OwnedColumnValue, TableSchema, MAX_BLOCK_ROWS, MAX_DICT_ENTRIES,
};

struct Xorshift64(u64);

impl Xorshift64 {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        if bound == 0 {
            0
        } else {
            (self.next_u64() as usize) % bound
        }
    }

    fn next_bool(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }
}

fn assert_values_bit_eq(a: &Option<OwnedColumnValue>, b: &Option<OwnedColumnValue>) {
    match (a, b) {
        (None, None) => {}
        (Some(OwnedColumnValue::Int64(x)), Some(OwnedColumnValue::Int64(y))) => assert_eq!(x, y),
        (Some(OwnedColumnValue::Float64(x)), Some(OwnedColumnValue::Float64(y))) => {
            assert_eq!(
                x.to_bits(),
                y.to_bits(),
                "float bit mismatch: {:016x} vs {:016x}",
                x.to_bits(),
                y.to_bits()
            );
        }
        (Some(OwnedColumnValue::Text(x)), Some(OwnedColumnValue::Text(y))) => assert_eq!(x, y),
        (Some(OwnedColumnValue::Blob(x)), Some(OwnedColumnValue::Blob(y))) => assert_eq!(x, y),
        _ => panic!("value variant mismatch: {:?} vs {:?}", a, b),
    }
}

fn roundtrip_and_check(col_type: ColumnType, owned: &[Option<OwnedColumnValue>]) -> Vec<u8> {
    let borrowed: Vec<Option<ColumnValue<'_>>> =
        owned.iter().map(|o| o.as_ref().map(|v| v.as_borrowed())).collect();
    let mut buf = Vec::new();
    encode_column(col_type, &borrowed, &mut buf).unwrap();

    let decoded = decode_column(&buf, col_type, owned.len()).unwrap();
    assert_eq!(decoded.len(), owned.len());
    for (i, (orig, dec)) in owned.iter().zip(decoded.iter()).enumerate() {
        assert_values_bit_eq(orig, dec);
        let single = decode_column_value(&buf, col_type, owned.len(), i).unwrap();
        assert_values_bit_eq(orig, &single);
    }
    buf
}

#[test]
fn table_schema_roundtrip_and_errors() {
    let schema = TableSchema {
        table_id: 0x1234,
        columns: vec![
            ColumnType::Int64,
            ColumnType::Float64,
            ColumnType::Text,
            ColumnType::Blob,
        ],
    };
    let mut buf = Vec::new();
    schema.encode_into(&mut buf).unwrap();
    assert_eq!(buf.len(), 8);
    let (decoded, consumed) = TableSchema::decode(&buf).unwrap();
    assert_eq!(decoded, schema);
    assert_eq!(consumed, buf.len());

    // Truncated header & body
    assert!(TableSchema::decode(&buf[..3]).is_err());
    assert!(TableSchema::decode(&buf[..7]).is_err());

    // Invalid column type tag
    let mut bad = buf.clone();
    bad[4] = 99;
    assert!(TableSchema::decode(&bad).is_err());

    // Too many columns
    let too_many = [0u8, 0u8, 0xFF, 0xFF];
    assert!(TableSchema::decode(&too_many).is_err());
}

#[test]
fn null_bitmap_helpers_and_dense_index() {
    assert_eq!(null_bitmap_len(0), 0);
    assert_eq!(null_bitmap_len(1), 1);
    assert_eq!(null_bitmap_len(7), 1);
    assert_eq!(null_bitmap_len(8), 1);
    assert_eq!(null_bitmap_len(9), 2);
    assert_eq!(null_bitmap_len(64), 8);
    assert_eq!(null_bitmap_len(255), 32);
    assert_eq!(null_bitmap_len(MAX_BLOCK_ROWS), 32);

    let mut bitmap = vec![0u8; 32];
    let present_rows = [0, 3, 7, 8, 63, 64, 65, 127, 128, 200, 254, 255];
    for &r in &present_rows {
        bitmap[r >> 3] |= 1u8 << (r & 7);
    }
    let mut expected_dense = 0usize;
    for r in 0..256 {
        let p = present_rows.contains(&r);
        assert_eq!(is_present(&bitmap, r), p);
        assert_eq!(dense_index(&bitmap, r), expected_dense);
        if p {
            expected_dense += 1;
        }
    }
}

#[test]
fn lengths_across_byte_and_word_boundaries() {
    let lengths = [0, 1, 7, 8, 9, 64, 255, 256];
    for len in lengths {
        // Int64
        let ints: Vec<Option<OwnedColumnValue>> = (0..len)
            .map(|i| {
                if i % 3 == 0 {
                    None
                } else {
                    Some(OwnedColumnValue::Int64(i as i64 * 17 - 100))
                }
            })
            .collect();
        roundtrip_and_check(ColumnType::Int64, &ints);

        // Float64
        let floats: Vec<Option<OwnedColumnValue>> = (0..len)
            .map(|i| {
                if i % 4 == 1 {
                    None
                } else {
                    Some(OwnedColumnValue::Float64(i as f64 * 0.25))
                }
            })
            .collect();
        roundtrip_and_check(ColumnType::Float64, &floats);

        // Text
        let texts: Vec<Option<OwnedColumnValue>> = (0..len)
            .map(|i| {
                if i % 5 == 2 {
                    None
                } else {
                    Some(OwnedColumnValue::Text(format!("row-{:04}", i)))
                }
            })
            .collect();
        roundtrip_and_check(ColumnType::Text, &texts);

        // Blob
        let blobs: Vec<Option<OwnedColumnValue>> = (0..len)
            .map(|i| {
                if i % 2 == 1 {
                    None
                } else {
                    Some(OwnedColumnValue::Blob(vec![(i & 0xff) as u8; i % 7]))
                }
            })
            .collect();
        roundtrip_and_check(ColumnType::Blob, &blobs);
    }
}

#[test]
fn int64_extremes_and_alternating_min_max() {
    let extreme = vec![
        Some(OwnedColumnValue::Int64(i64::MIN)),
        Some(OwnedColumnValue::Int64(i64::MAX)),
        Some(OwnedColumnValue::Int64(i64::MIN)),
        Some(OwnedColumnValue::Int64(i64::MAX)),
        Some(OwnedColumnValue::Int64(0)),
        Some(OwnedColumnValue::Int64(-1)),
        Some(OwnedColumnValue::Int64(1)),
        Some(OwnedColumnValue::Int64(i64::MIN + 1)),
        Some(OwnedColumnValue::Int64(i64::MAX - 1)),
    ];
    roundtrip_and_check(ColumnType::Int64, &extreme);

    // Pure alternating MIN/MAX across 64 rows
    let alt: Vec<Option<OwnedColumnValue>> = (0..64)
        .map(|i| {
            Some(OwnedColumnValue::Int64(if i % 2 == 0 {
                i64::MIN
            } else {
                i64::MAX
            }))
        })
        .collect();
    roundtrip_and_check(ColumnType::Int64, &alt);
}

#[test]
fn null_modes_all_null_all_present_single_and_sparse() {
    // All null
    let all_null = vec![None; 64];
    let buf = roundtrip_and_check(ColumnType::Int64, &all_null);
    assert_eq!(buf, vec![NullMode::AllNull as u8]);
    assert!(decode_column_value(&buf, ColumnType::Int64, 64, 0)
        .unwrap()
        .is_none());
    assert!(decode_column_value(&buf, ColumnType::Int64, 64, 64).is_err());

    // All present
    let all_present = vec![Some(OwnedColumnValue::Int64(42)); 64];
    let buf = roundtrip_and_check(ColumnType::Int64, &all_present);
    assert_eq!(buf[0], NullMode::AllPresent as u8);

    // Single non-null
    let mut single = vec![None; 32];
    single[19] = Some(OwnedColumnValue::Text("only-one".to_owned()));
    let buf = roundtrip_and_check(ColumnType::Text, &single);
    assert_eq!(buf[0], NullMode::Bitmap as u8);

    // Sparse nulls
    let mut sparse = vec![Some(OwnedColumnValue::Blob(vec![1, 2, 3])); 128];
    sparse[0] = None;
    sparse[63] = None;
    sparse[64] = None;
    sparse[127] = None;
    let buf = roundtrip_and_check(ColumnType::Blob, &sparse);
    assert_eq!(buf[0], NullMode::Bitmap as u8);
}

#[test]
fn codec_selection_rle_delta_prefix_and_dict_boundary() {
    // Int64 constant (len 64: RLE ties DeltaForBitpack at 11B payload, RLE preferred on tie)
    let const_ints = vec![Some(OwnedColumnValue::Int64(123456789)); 64];
    let buf = roundtrip_and_check(ColumnType::Int64, &const_ints);
    assert_eq!(buf[0], NullMode::AllPresent as u8);
    assert_eq!(buf[1], IntEncoding::Rle as u8);
    assert!(buf.len() < 20);

    // Int64 monotonic -> DeltaForBitpack
    let mono_ints: Vec<Option<OwnedColumnValue>> = (0..128)
        .map(|i| Some(OwnedColumnValue::Int64(1_000_000 + i * 3)))
        .collect();
    let buf = roundtrip_and_check(ColumnType::Int64, &mono_ints);
    assert_eq!(buf[0], NullMode::AllPresent as u8);
    assert_eq!(buf[1], IntEncoding::DeltaForBitpack as u8);
    assert!(buf.len() < 32);

    // Float64 constant -> RLE
    let const_floats = vec![Some(OwnedColumnValue::Float64(3.14159)); 128];
    let buf = roundtrip_and_check(ColumnType::Float64, &const_floats);
    assert_eq!(buf[0], NullMode::AllPresent as u8);
    assert_eq!(buf[1], FloatEncoding::Rle as u8);
    assert!(buf.len() < 20);

    // URL/path-like strings -> PrefixDelta
    let urls: Vec<Option<OwnedColumnValue>> = (0..128)
        .map(|i| {
            Some(OwnedColumnValue::Text(format!(
                "https://storage.morze.internal/v1/cluster/alpha/shard/object-{:06}",
                i
            )))
        })
        .collect();
    let buf = roundtrip_and_check(ColumnType::Text, &urls);
    assert_eq!(buf[0], NullMode::AllPresent as u8);
    assert_eq!(buf[1], BytesEncoding::PrefixDelta as u8);

    // Dict boundary: 255 distinct (no shared prefix) repeated -> Dict
    let dict_255: Vec<Option<OwnedColumnValue>> = (0..512)
        .map(|i| {
            let id = (i % MAX_DICT_ENTRIES) as u64;
            Some(OwnedColumnValue::Text(format!(
                "{:016x}-payload",
                id.wrapping_mul(0x9e37_79b9_7f4a_7c15)
            )))
        })
        .collect();
    let buf = roundtrip_and_check(ColumnType::Text, &dict_255);
    assert_eq!(buf[0], NullMode::AllPresent as u8);
    assert_eq!(buf[1], BytesEncoding::Dict as u8);

    // Dict boundary: 256 distinct -> must NOT pick Dict, falls back cleanly
    let dict_256: Vec<Option<OwnedColumnValue>> = (0..512)
        .map(|i| {
            let id = (i % 256) as u64;
            Some(OwnedColumnValue::Text(format!(
                "{:016x}-payload",
                id.wrapping_mul(0x9e37_79b9_7f4a_7c15)
            )))
        })
        .collect();
    let buf = roundtrip_and_check(ColumnType::Text, &dict_256);
    assert_eq!(buf[0], NullMode::AllPresent as u8);
    assert_ne!(buf[1], BytesEncoding::Dict as u8);
}

#[test]
fn float64_special_values_roundtrip_bit_exact() {
    let custom_nan_1 = f64::from_bits(0x7ff8_0000_0000_1234);
    let custom_nan_2 = f64::from_bits(0xfff8_dead_beef_0001);
    let specials = vec![
        Some(OwnedColumnValue::Float64(0.0)),
        Some(OwnedColumnValue::Float64(-0.0)),
        Some(OwnedColumnValue::Float64(-0.0)),
        Some(OwnedColumnValue::Float64(0.0)),
        Some(OwnedColumnValue::Float64(f64::INFINITY)),
        Some(OwnedColumnValue::Float64(f64::NEG_INFINITY)),
        Some(OwnedColumnValue::Float64(f64::NAN)),
        Some(OwnedColumnValue::Float64(custom_nan_1)),
        Some(OwnedColumnValue::Float64(custom_nan_1)),
        Some(OwnedColumnValue::Float64(custom_nan_2)),
    ];
    roundtrip_and_check(ColumnType::Float64, &specials);
}

#[test]
fn type_mismatch_and_invalid_utf8_rejected() {
    let mut out = Vec::new();
    assert!(encode_column(
        ColumnType::Int64,
        &[Some(ColumnValue::Float64(1.0))],
        &mut out
    )
    .is_err());
    assert!(encode_column(
        ColumnType::Text,
        &[Some(ColumnValue::Blob(b"abc"))],
        &mut out
    )
    .is_err());
    assert!(encode_column(
        ColumnType::Blob,
        &[Some(ColumnValue::Text("abc"))],
        &mut out
    )
    .is_err());

    // Encode invalid UTF-8 as Blob, then try decoding as Text -> must fail
    let bad_utf8 = vec![Some(OwnedColumnValue::Blob(vec![0xff, 0xfe, 0x80]))];
    let buf = roundtrip_and_check(ColumnType::Blob, &bad_utf8);
    assert!(decode_column(&buf, ColumnType::Text, 1).is_err());
    assert!(decode_column_value(&buf, ColumnType::Text, 1, 0).is_err());

    // Trailing garbage rejected
    let mut with_garbage = buf.clone();
    with_garbage.push(0xAA);
    assert!(decode_column(&with_garbage, ColumnType::Blob, 1).is_err());

    // Non-zero trailing unused null bitmap bits rejected
    let vals = vec![Some(OwnedColumnValue::Int64(1)), None, Some(OwnedColumnValue::Int64(3))];
    let mut buf = roundtrip_and_check(ColumnType::Int64, &vals);
    buf[1] |= 0b1000_0000;
    assert!(decode_column(&buf, ColumnType::Int64, 3).is_err());
    assert!(decode_column_value(&buf, ColumnType::Int64, 3, 0).is_err());
}

#[test]
fn truncated_and_bit_flipped_buffers_never_panic() {
    let mut rng = Xorshift64(0xCAFE_BABE_1234_5678);
    let datasets: Vec<(ColumnType, Vec<Option<OwnedColumnValue>>)> = vec![
        (
            ColumnType::Int64,
            (0..32)
                .map(|i| {
                    if i % 5 == 0 {
                        None
                    } else {
                        Some(OwnedColumnValue::Int64(i as i64 * 11))
                    }
                })
                .collect(),
        ),
        (
            ColumnType::Float64,
            vec![Some(OwnedColumnValue::Float64(1.5)); 32],
        ),
        (
            ColumnType::Text,
            (0..32)
                .map(|i| {
                    if i % 7 == 0 {
                        None
                    } else {
                        Some(OwnedColumnValue::Text(format!("prefix/item/{}", i % 4)))
                    }
                })
                .collect(),
        ),
    ];

    for (col_type, vals) in datasets {
        let buf = roundtrip_and_check(col_type, &vals);
        // Every truncation strictly fails
        for cut in 0..buf.len() {
            let res = decode_column(&buf[..cut], col_type, vals.len());
            assert!(
                res.is_err(),
                "expected error for truncated {:?} buffer cut={}/{}",
                col_type,
                cut,
                buf.len()
            );
            let _ = decode_column_value(&buf[..cut], col_type, vals.len(), 0);
        }
        // Bit flips never panic
        for _ in 0..200 {
            let mut mutated = buf.clone();
            let byte_idx = rng.next_usize(mutated.len());
            let bit = 1u8 << (rng.next_u64() & 7);
            mutated[byte_idx] ^= bit;
            let _ = decode_column(&mutated, col_type, vals.len());
            let row = rng.next_usize(vals.len());
            let _ = decode_column_value(&mutated, col_type, vals.len(), row);
        }
    }
}

#[test]
fn seeded_fuzz_roundtrip_1000_iterations() {
    let mut rng = Xorshift64(0x9E37_79B9_7F4A_7C15);
    for _ in 0..1000 {
        let num_rows = rng.next_usize(MAX_BLOCK_ROWS + 1);
        let null_mode = rng.next_usize(4);
        let col_type = match rng.next_usize(4) {
            0 => ColumnType::Int64,
            1 => ColumnType::Float64,
            2 => ColumnType::Text,
            _ => ColumnType::Blob,
        };
        let pattern = rng.next_usize(3);

        let mut owned = Vec::with_capacity(num_rows);
        for i in 0..num_rows {
            let is_null = match null_mode {
                0 => false,
                1 => true,
                2 => rng.next_bool(1, 5),
                _ => rng.next_bool(4, 5),
            };
            if is_null {
                owned.push(None);
                continue;
            }
            let val = match col_type {
                ColumnType::Int64 => {
                    let v = match pattern {
                        0 => 42i64,
                        1 => (i as i64).wrapping_mul(7).wrapping_add(rng.next_u64() as i64 & 3),
                        _ => rng.next_u64() as i64,
                    };
                    OwnedColumnValue::Int64(v)
                }
                ColumnType::Float64 => {
                    let bits = match pattern {
                        0 => 0x4009_21fb_5444_2d18u64,
                        1 => {
                            if rng.next_bool(1, 2) {
                                0x8000_0000_0000_0000u64 // -0.0
                            } else {
                                0x7ff8_0000_0000_0000u64 | (rng.next_u64() & 0x000f_ffff)
                            }
                        }
                        _ => rng.next_u64(),
                    };
                    OwnedColumnValue::Float64(f64::from_bits(bits))
                }
                ColumnType::Text => {
                    let s = match pattern {
                        0 => format!("dict-{}", rng.next_usize(5)),
                        1 => format!("https://example.com/a/b/c/{:04}", i),
                        _ => {
                            let len = rng.next_usize(24);
                            let mut s = String::with_capacity(len);
                            for _ in 0..len {
                                let ch = (b'a' + (rng.next_usize(26) as u8)) as char;
                                s.push(ch);
                            }
                            s
                        }
                    };
                    OwnedColumnValue::Text(s)
                }
                ColumnType::Blob => {
                    let b = match pattern {
                        0 => vec![0xAA; rng.next_usize(4)],
                        1 => {
                            let mut v = b"shared-header-".to_vec();
                            v.push(i as u8);
                            v
                        }
                        _ => {
                            let len = rng.next_usize(20);
                            (0..len).map(|_| rng.next_u64() as u8).collect()
                        }
                    };
                    OwnedColumnValue::Blob(b)
                }
            };
            owned.push(Some(val));
        }

        let buf = roundtrip_and_check(col_type, &owned);
        if num_rows > 0 {
            let probe = rng.next_usize(num_rows);
            let single = decode_column_value(&buf, col_type, num_rows, probe).unwrap();
            assert_values_bit_eq(&owned[probe], &single);
        }
    }
}
