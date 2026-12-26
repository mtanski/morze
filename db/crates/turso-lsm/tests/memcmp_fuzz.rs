use std::cmp::Ordering;

use morzedb_turso_lsm::memcmp::{encoded_key_prefix_len_with_specs, is_valid_column_lead_byte};
use morzedb_turso_lsm::{
    decode_key, decode_single_i64, encode_key, encode_row_key, xxh3_64_be, Collation, KeyCol,
    KeySpec, OwnedKeyCol,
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
                -f64::from_bits(1),
                -0.0,
                0.0,
                f64::from_bits(1),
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
            let f = f64::from_bits(rng.next_u64());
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
                    5 => ' ',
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
            Collation::Rtrim => CollationSeq::Rtrim,
        };
        let va = to_turso_value(&a[i]);
        let vb = to_turso_value(&b[i]);
        let ord = compare_immutable_single(&va.as_ref(), &vb.as_ref(), collation);
        let ord = if spec.desc { ord.reverse() } else { ord };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

#[test]
fn memcmp_fuzz_10k_matches_turso_oracle_and_prefix_len() {
    let mut rng = Rng(0xC0FF_EE42_1337_BEEF);
    for _ in 0..10_000 {
        let ncols = 1 + rng.next_usize(4);
        let specs: Vec<KeySpec> = (0..ncols)
            .map(|_| KeySpec {
                desc: rng.next_usize(2) == 1,
                collation: match rng.next_usize(3) {
                    0 => Collation::Binary,
                    1 => Collation::NoCase,
                    _ => Collation::Rtrim,
                },
            })
            .collect();
        let mut a: Vec<OwnedKeyCol> = (0..ncols).map(|_| gen_owned_col(&mut rng)).collect();
        let mut b: Vec<OwnedKeyCol> = (0..ncols).map(|_| gen_owned_col(&mut rng)).collect();
        // `turso_core::CollationSeq::nocase_cmp` stops at the first NUL byte and
        // compares string lengths, so keep embedded-NUL fuzzing on Binary/Rtrim.
        for (i, spec) in specs.iter().enumerate() {
            if spec.collation == Collation::NoCase {
                if let OwnedKeyCol::Text(ref mut s) = a[i] {
                    s.retain(|ch| ch != '\0');
                }
                if let OwnedKeyCol::Text(ref mut s) = b[i] {
                    s.retain(|ch| ch != '\0');
                }
            }
        }
        let ka: Vec<KeyCol<'_>> = a.iter().map(to_key_col).collect();
        let kb: Vec<KeyCol<'_>> = b.iter().map(to_key_col).collect();
        let ea = encode_key(&ka, &specs);
        let eb = encode_key(&kb, &specs);
        assert!(is_valid_column_lead_byte(ea[0]));
        assert!(is_valid_column_lead_byte(eb[0]));
        assert_eq!(
            encoded_key_prefix_len_with_specs(&ea, ncols, &specs).unwrap(),
            ea.len()
        );
        assert_eq!(
            ea.cmp(&eb),
            compare_tuples_oracle(&a, &b, &specs),
            "mismatch for a={a:?} b={b:?} specs={specs:?}"
        );
        if specs.iter().all(|s| s.collation == Collation::Binary) {
            let da = decode_key(&ea, &specs).unwrap();
            assert_eq!(da.len(), a.len());
        }
    }
}

#[test]
fn memcmp_special_cases_rtrim_nocase_desc_and_row_key() {
    let asc = [KeySpec::asc()];
    assert_eq!(
        encode_key(&[KeyCol::Int(1)], &asc),
        encode_key(&[KeyCol::Real(1.0)], &asc)
    );
    assert!(
        encode_key(&[KeyCol::Int(9_007_199_254_740_992)], &asc)
            < encode_key(&[KeyCol::Int(9_007_199_254_740_993)], &asc)
    );
    assert!(
        encode_key(&[KeyCol::Int(i64::MAX)], &asc)
            < encode_key(&[KeyCol::Real(i64::MAX as f64)], &asc)
    );

    let nocase = [KeySpec::asc().with_collation(Collation::NoCase)];
    assert_eq!(
        encode_key(&[KeyCol::Text("AbC\0xYz")], &nocase),
        encode_key(&[KeyCol::Text("abc\0XYZ")], &nocase)
    );

    let rtrim = [KeySpec::asc().with_collation(Collation::Rtrim)];
    assert_eq!(
        encode_key(&[KeyCol::Text("abc")], &rtrim),
        encode_key(&[KeyCol::Text("abc   ")], &rtrim)
    );
    assert!(encode_key(&[KeyCol::Text("abc  ")], &rtrim) < encode_key(&[KeyCol::Text("abd")], &rtrim));

    let desc = [KeySpec::desc()];
    assert!(encode_key(&[KeyCol::Int(10)], &desc) < encode_key(&[KeyCol::Int(2)], &desc));
    assert!(encode_key(&[KeyCol::Null], &desc) > encode_key(&[KeyCol::Blob(b"z")], &desc));

    let prefix = xxh3_64_be(b"tenant-42");
    let k1 = encode_row_key(&prefix, 7, &encode_key(&[KeyCol::Int(1)], &asc));
    let k2 = encode_row_key(&prefix, 7, &encode_key(&[KeyCol::Int(2)], &asc));
    let k_other = encode_row_key(&prefix, 8, &encode_key(&[KeyCol::Int(0)], &asc));
    assert!(k1 < k2);
    assert!(k2 < k_other);

    for b in 0x04u8..=0xFB {
        assert!(!is_valid_column_lead_byte(b));
    }
}

#[test]
fn decode_single_i64_matches_decode_key_and_rejects_invalid() {
    let asc = [KeySpec::asc()];
    let desc = [KeySpec::desc()];
    let specials = [
        i64::MIN,
        i64::MIN + 1,
        -(1i64 << 53) - 1,
        -(1i64 << 53),
        -1,
        0,
        1,
        (1i64 << 53),
        (1i64 << 53) + 1,
        i64::MAX - 1,
        i64::MAX,
    ];
    for &v in &specials {
        let enc = encode_key(&[KeyCol::Int(v)], &asc);
        let expected = match decode_key(&enc, &asc).unwrap().as_slice() {
            [OwnedKeyCol::Int(id)] => *id,
            other => panic!("expected single Int, got {other:?}"),
        };
        assert_eq!(decode_single_i64(&enc).unwrap(), expected);
        assert_eq!(expected, v);

        // Truncated prefixes must fail.
        for cut in 0..enc.len() {
            assert!(
                decode_single_i64(&enc[..cut]).is_err(),
                "expected error on truncated len {cut} for {v}"
            );
        }

        // Trailing bytes must fail.
        let mut with_trailing = enc.clone();
        with_trailing.push(0x00);
        assert!(decode_single_i64(&with_trailing).is_err());
        let mut with_two_cols = encode_key(&[KeyCol::Int(v), KeyCol::Int(1)], &asc);
        assert!(decode_single_i64(&with_two_cols).is_err());
        with_two_cols.clear();
    }

    // Empty input and invalid tags.
    assert!(decode_single_i64(&[]).is_err());
    assert!(decode_single_i64(&[0x01]).is_err());
    assert!(decode_single_i64(&[0x01, 0xFF]).is_err());
    assert!(decode_single_i64(&[0x55]).is_err());

    // Non-integer valid columns must fail.
    for non_int in [
        KeyCol::Null,
        KeyCol::Text("42"),
        KeyCol::Blob(b"42"),
        KeyCol::Real(1.5),
        KeyCol::Real(f64::INFINITY),
        KeyCol::Real(f64::NEG_INFINITY),
        KeyCol::Real(i64::MAX as f64),
    ] {
        let enc = encode_key(&[non_int], &asc);
        assert!(
            decode_single_i64(&enc).is_err(),
            "expected error for non-int {non_int:?}"
        );
    }

    // DESC-encoded integer must fail (inverted tag is not ASC TAG_NUM).
    for &v in &[i64::MIN, -1, 0, 1, i64::MAX] {
        let enc = encode_key(&[KeyCol::Int(v)], &desc);
        assert!(decode_single_i64(&enc).is_err());
    }
}
