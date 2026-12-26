use std::cmp::Ordering;

use morzedb_turso_lsm::{
    decode_bool, decode_i64_compact, decode_key, encode_bool, encode_i64_compact, encode_key,
    encode_row_key, xxh3_64_be, Collation, KeyCol, KeySpec, OwnedKeyCol,
};
use turso_core::types::{compare_immutable_single, CollationSeq};
use turso_core::{NonNan, Numeric, Value};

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

fn gen_owned_col(rng: &mut Rng) -> OwnedKeyCol {
    match rng.next_usize(12) {
        0 => OwnedKeyCol::Null,
        1 => {
            let special = [
                i64::MIN,
                i64::MIN + 1,
                -(1i64 << 53) - 1,
                -(1i64 << 53),
                -(1i64 << 53) + 1,
                -1,
                0,
                1,
                (1i64 << 53) - 1,
                1i64 << 53,
                (1i64 << 53) + 1,
                i64::MAX - 1,
                i64::MAX,
            ];
            OwnedKeyCol::Int(special[rng.next_usize(special.len())])
        }
        2 => OwnedKeyCol::Int(rng.next_u64() as i64),
        3 => {
            let special = [
                f64::NEG_INFINITY,
                f64::MIN,
                -((1i64 << 53) as f64),
                -1.5,
                -1.0,
                -f64::MIN_POSITIVE,
                -f64::from_bits(1), // smallest negative subnormal
                -0.0,
                0.0,
                f64::from_bits(1), // smallest positive subnormal
                f64::MIN_POSITIVE,
                0.5,
                1.0,
                1.5,
                (1i64 << 53) as f64,
                i64::MAX as f64,
                f64::MAX,
                f64::INFINITY,
            ];
            OwnedKeyCol::Real(special[rng.next_usize(special.len())])
        }
        4 => {
            let bits = rng.next_u64();
            let f = f64::from_bits(bits);
            if f.is_nan() {
                OwnedKeyCol::Null
            } else {
                OwnedKeyCol::Real(f)
            }
        }
        5 | 6 | 7 => {
            let len = rng.next_usize(10);
            let mut s = String::with_capacity(len);
            for _ in 0..len {
                let ch = match rng.next_usize(8) {
                    0 => '\0',
                    1 => 'a',
                    2 => 'A',
                    3 => 'z',
                    4 => 'Z',
                    5 => '0',
                    6 => '\u{00e9}',
                    _ => char::from(b'a' + (rng.next_usize(26) as u8)),
                };
                s.push(ch);
            }
            OwnedKeyCol::Text(s)
        }
        8 | 9 | 10 => {
            let len = rng.next_usize(10);
            let mut b = Vec::with_capacity(len);
            for _ in 0..len {
                let byte = match rng.next_usize(6) {
                    0 => 0x00,
                    1 => 0x01,
                    2 => 0x7F,
                    3 => 0xFE,
                    4 => 0xFF,
                    _ => rng.next_u64() as u8,
                };
                b.push(byte);
            }
            OwnedKeyCol::Blob(b)
        }
        _ => {
            // Near 2^53 integers/floats for precision boundary stress.
            let base = 1i64 << 53;
            let delta = (rng.next_usize(7) as i64) - 3;
            if rng.next_usize(2) == 0 {
                OwnedKeyCol::Int(base + delta)
            } else {
                OwnedKeyCol::Real((base + delta) as f64)
            }
        }
    }
}

fn to_key_col(c: &OwnedKeyCol) -> KeyCol<'_> {
    match c {
        OwnedKeyCol::Null => KeyCol::Null,
        OwnedKeyCol::Int(i) => KeyCol::Int(*i),
        OwnedKeyCol::Real(f) => KeyCol::Real(*f),
        OwnedKeyCol::Text(s) => KeyCol::Text(s.as_str()),
        OwnedKeyCol::Blob(b) => KeyCol::Blob(b.as_slice()),
    }
}

fn to_turso_value(c: &OwnedKeyCol) -> Value {
    match c {
        OwnedKeyCol::Null => Value::Null,
        OwnedKeyCol::Int(i) => Value::Numeric(Numeric::Integer(*i)),
        OwnedKeyCol::Real(f) => match NonNan::new(*f) {
            Some(nn) => Value::Numeric(Numeric::Float(nn)),
            None => Value::Null,
        },
        OwnedKeyCol::Text(s) => Value::build_text(s.clone()),
        OwnedKeyCol::Blob(b) => Value::Blob(b.clone()),
    }
}

fn compare_tuples_oracle(a: &[OwnedKeyCol], b: &[OwnedKeyCol], specs: &[KeySpec]) -> Ordering {
    for i in 0..a.len().min(b.len()) {
        let spec = specs[i];
        let collation = match spec.collation {
            Collation::Binary => CollationSeq::Binary,
            Collation::NoCase => CollationSeq::NoCase,
        };
        let va = to_turso_value(&a[i]);
        let vb = to_turso_value(&b[i]);
        let ord = compare_immutable_single(va.as_ref(), vb.as_ref(), collation);
        let ord = if spec.desc { ord.reverse() } else { ord };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

#[test]
fn memcmp_oracle_fuzz_100k() {
    let mut rng = Rng(0xDEAD_BEEF_CAFE_BABE);
    for iter in 0..100_000usize {
        let ncols = 1 + rng.next_usize(3);
        let mut specs = Vec::with_capacity(ncols);
        let mut a = Vec::with_capacity(ncols);
        let mut b = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            let collation = if rng.next_usize(2) == 1 {
                Collation::NoCase
            } else {
                Collation::Binary
            };
            specs.push(KeySpec {
                desc: rng.next_usize(2) == 1,
                collation,
            });
            let mut ca = gen_owned_col(&mut rng);
            let mut cb = gen_owned_col(&mut rng);
            // turso_core::CollationSeq::nocase_cmp stops at the first NUL byte
            // and compares string lengths, so keep embedded NUL fuzzing on Binary.
            if collation == Collation::NoCase {
                if let OwnedKeyCol::Text(ref mut s) = ca {
                    s.retain(|ch| ch != '\0');
                }
                if let OwnedKeyCol::Text(ref mut s) = cb {
                    s.retain(|ch| ch != '\0');
                }
            }
            a.push(ca);
            b.push(cb);
        }

        let a_refs: Vec<KeyCol<'_>> = a.iter().map(to_key_col).collect();
        let b_refs: Vec<KeyCol<'_>> = b.iter().map(to_key_col).collect();
        let ea = encode_key(&a_refs, &specs);
        let eb = encode_key(&b_refs, &specs);

        let expected = compare_tuples_oracle(&a, &b, &specs);
        let actual = ea.cmp(&eb);
        assert_eq!(
            actual, expected,
            "iter {iter}: order mismatch\n  specs={specs:?}\n  a={a:?}\n  b={b:?}\n  ea={ea:02x?}\n  eb={eb:02x?}"
        );

        // Verify round-trip decoding preserves exact comparison equivalence.
        if iter < 5_000 {
            let da = decode_key(&ea, &specs).expect("decode a");
            assert_eq!(da.len(), a.len());
            assert_eq!(compare_tuples_oracle(&a, &da, &specs), Ordering::Equal);
        }
    }
}

#[test]
fn memcmp_special_edge_cases() {
    let asc = [KeySpec::asc()];
    let e_neg_zero = encode_key(&[KeyCol::Real(-0.0)], &asc);
    let e_pos_zero = encode_key(&[KeyCol::Real(0.0)], &asc);
    let e_int_zero = encode_key(&[KeyCol::Int(0)], &asc);
    assert_eq!(e_neg_zero, e_pos_zero);
    assert_eq!(e_pos_zero, e_int_zero);

    assert_eq!(
        encode_key(&[KeyCol::Int(1)], &asc),
        encode_key(&[KeyCol::Real(1.0)], &asc)
    );
    assert!(
        encode_key(&[KeyCol::Int(9_007_199_254_740_992)], &asc)
            < encode_key(&[KeyCol::Int(9_007_199_254_740_993)], &asc)
    );
    assert!(
        encode_key(&[KeyCol::Real(9_007_199_254_740_992.0)], &asc)
            < encode_key(&[KeyCol::Int(9_007_199_254_740_993)], &asc)
    );
    assert!(
        encode_key(&[KeyCol::Int(i64::MAX)], &asc)
            < encode_key(&[KeyCol::Real(i64::MAX as f64)], &asc)
    );
    assert_eq!(
        encode_key(&[KeyCol::Int(i64::MIN)], &asc),
        encode_key(&[KeyCol::Real(i64::MIN as f64)], &asc)
    );

    let nocase = [KeySpec::asc().with_collation(Collation::NoCase)];
    assert_eq!(
        encode_key(&[KeyCol::Text("AbC\0xYz")], &nocase),
        encode_key(&[KeyCol::Text("abc\0XYZ")], &nocase)
    );

    let desc = [KeySpec::desc()];
    assert!(encode_key(&[KeyCol::Int(10)], &desc) < encode_key(&[KeyCol::Int(2)], &desc));
    assert!(encode_key(&[KeyCol::Null], &desc) > encode_key(&[KeyCol::Blob(b"z")], &desc));

    let prefix = xxh3_64_be(b"tenant-42");
    let k1 = encode_row_key(&prefix, 7, &encode_key(&[KeyCol::Int(1)], &asc));
    let k2 = encode_row_key(&prefix, 7, &encode_key(&[KeyCol::Int(2)], &asc));
    let k_other = encode_row_key(&prefix, 8, &encode_key(&[KeyCol::Int(0)], &asc));
    assert!(k1 < k2);
    assert!(k2 < k_other);
}

#[test]
fn compact_i64_and_bool_fuzz_50k() {
    let mut rng = Rng(0x55AA_1234_9876_FEDC);
    let specials = [
        i64::MIN,
        i64::MIN + 1,
        -(1i64 << 56) - 1,
        -(1i64 << 56),
        -(1i64 << 48),
        -(1i64 << 32),
        -(1i64 << 16),
        -256,
        -255,
        -128,
        -65,
        -64,
        -63,
        -2,
        -1,
        0,
        1,
        2,
        63,
        64,
        65,
        127,
        128,
        255,
        256,
        1i64 << 16,
        1i64 << 32,
        1i64 << 48,
        1i64 << 56,
        i64::MAX - 1,
        i64::MAX,
    ];

    let mut values = Vec::with_capacity(50_000);
    values.extend_from_slice(&specials);
    while values.len() < 50_000 {
        let v = match rng.next_usize(6) {
            0 => (rng.next_u64() % 256) as i64 - 128,
            1 => (rng.next_u64() % 65536) as i64 - 32768,
            2 => (rng.next_u64() as i32) as i64,
            _ => rng.next_u64() as i64,
        };
        values.push(v);
    }

    let mut encoded = Vec::with_capacity(values.len());
    let mut buf = Vec::with_capacity(16);
    for &v in &values {
        buf.clear();
        encode_i64_compact(&mut buf, v);
        assert!(
            (1..=9).contains(&buf.len()),
            "compact length out of range for {v}: {}",
            buf.len()
        );
        let (decoded, consumed) = decode_i64_compact(&buf).expect("decode compact i64");
        assert_eq!(decoded, v, "round-trip mismatch for {v}");
        assert_eq!(consumed, buf.len());
        encoded.push((v, buf.clone()));
    }

    // Sort by numeric value and verify strict monotonicity across all adjacent pairs.
    encoded.sort_by_key(|(v, _)| *v);
    for i in 0..encoded.len() - 1 {
        let (a, ref ea) = encoded[i];
        let (b, ref eb) = encoded[i + 1];
        assert_eq!(
            ea.cmp(eb),
            a.cmp(&b),
            "order mismatch: a={a} ({ea:02x?}) vs b={b} ({eb:02x?})"
        );
    }

    // Verify single-byte compactness on small values.
    for v in -64i64..=63 {
        buf.clear();
        encode_i64_compact(&mut buf, v);
        assert_eq!(buf.len(), 1, "expected 1 byte for {v}");
    }

    // Verify boolean encoding, ordering, round-trip, and invalid byte rejection.
    let mut bf = Vec::new();
    let mut bt = Vec::new();
    encode_bool(&mut bf, false);
    encode_bool(&mut bt, true);
    assert_eq!(bf.len(), 1);
    assert_eq!(bt.len(), 1);
    assert!(bf < bt);
    assert_eq!(decode_bool(&bf).unwrap(), (false, 1));
    assert_eq!(decode_bool(&bt).unwrap(), (true, 1));
    assert!(decode_bool(&[]).is_err());
    assert!(decode_bool(&[2]).is_err());
    assert!(decode_i64_compact(&[]).is_err());
    assert!(decode_i64_compact(&[0x38, 0x80]).is_err()); // truncated 8-byte payload

    // Verify non-canonical overlong compact i64 encodings are rejected.
    assert!(decode_i64_compact(&[0xC1, 0x00, 0x05]).is_err()); // overlong 5
    assert!(decode_i64_compact(&[0xC0, 0x05]).is_err()); // inline 5 in 2 bytes
    assert!(decode_i64_compact(&[0xC1, 0x00, 0x40]).is_err()); // overlong 64
    assert!(decode_i64_compact(&[0x38, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]).is_err()); // overlong -1
    assert!(decode_i64_compact(&[0x3F, 0xFF]).is_err()); // inline -1 in 2 bytes
    assert!(decode_i64_compact(&[0x3E, 0xFF, 0x80]).is_err()); // overlong -128
}
