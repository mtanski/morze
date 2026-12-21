//! Typed payloads: the Encodable/Decodable traits the RPC authoring
//! layer speaks (docs/network/rpc-layer.md section 2). One wire
//! format, no serde: fields in declaration order, little-endian,
//! lengths explicit. Every decode is total — truncated or oversized
//! input is a typed error, never a panic.

/// Encode one value onto the end of `out`.
pub trait Encodable {
    fn encode(&self, out: &mut Vec<u8>);

    /// The encoded size, for capacity hints. Must match what `encode`
    /// writes.
    fn encoded_len(&self) -> usize;
}

/// Try to decode one value from the front of `bytes`, returning the
/// value and how many bytes it consumed. `None` on any malformed
/// layout: too short, or a length field running past the end.
pub trait Decodable: Sized {
    fn decode(bytes: &[u8]) -> Option<(Self, usize)>;
}

/// A u32 length prefix, then the bytes.
impl Encodable for [u8] {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.len() as u32).to_le_bytes());
        out.extend_from_slice(self);
    }
    fn encoded_len(&self) -> usize {
        4 + self.len()
    }
}

impl Encodable for Vec<u8> {
    fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&(self.len() as u32).to_le_bytes());
        out.extend_from_slice(self);
    }
    fn encoded_len(&self) -> usize {
        4 + self.len()
    }
}

impl Decodable for Vec<u8> {
    fn decode(bytes: &[u8]) -> Option<(Self, usize)> {
        if bytes.len() < 4 {
            return None;
        }
        let len = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
        if bytes.len() < 4 + len {
            return None;
        }
        Some((bytes[4..4 + len].to_vec(), 4 + len))
    }
}

/// A u32 length prefix (bytes), then UTF-8.
impl Encodable for String {
    fn encode(&self, out: &mut Vec<u8>) {
        self.as_bytes().encode(out)
    }
    fn encoded_len(&self) -> usize {
        4 + self.len()
    }
}

impl Decodable for String {
    fn decode(bytes: &[u8]) -> Option<(Self, usize)> {
        let (raw, used) = Vec::<u8>::decode(bytes)?;
        Some((String::from_utf8(raw).ok()?, used))
    }
}

macro_rules! int_codec {
    ($t:ty, $n:expr) => {
        impl Encodable for $t {
            fn encode(&self, out: &mut Vec<u8>) {
                out.extend_from_slice(&self.to_le_bytes());
            }
            fn encoded_len(&self) -> usize {
                $n
            }
        }
        impl Decodable for $t {
            fn decode(bytes: &[u8]) -> Option<(Self, usize)> {
                if bytes.len() < $n {
                    return None;
                }
                let mut b = [0u8; $n];
                b.copy_from_slice(&bytes[..$n]);
                Some((<$t>::from_le_bytes(b), $n))
            }
        }
    };
}

int_codec!(u8, 1);
int_codec!(u16, 2);
int_codec!(u32, 4);
int_codec!(u64, 8);
int_codec!(i32, 4);
int_codec!(i64, 8);

/// Tuples encode field by field (no tag, no padding): the caller's
/// declaration order is the wire order.
macro_rules! tuple_codec {
    ($($name:ident),+) => {
        #[allow(non_snake_case)]
        impl<$($name: Encodable),+> Encodable for ($($name,)+) {
            fn encode(&self, out: &mut Vec<u8>) {
                #[allow(non_snake_case)]
                let ($(ref $name,)+) = *self;
                $($name.encode(out);)+
            }
            fn encoded_len(&self) -> usize {
                #[allow(non_snake_case)]
                let ($(ref $name,)+) = *self;
                0 $(+ $name.encoded_len())+
            }
        }
        #[allow(non_snake_case)]
        impl<$($name: Decodable),+> Decodable for ($($name,)+) {
            fn decode(bytes: &[u8]) -> Option<(Self, usize)> {
                let mut used = 0;
                let mut rest = bytes;
                $(
                    let ($name, n) = $name::decode(rest)?;
                    rest = &rest[n..];
                    used += n;
                )+
                let _ = rest;
                Some((($($name,)+), used))
            }
        }
    };
}

tuple_codec!(A);
tuple_codec!(A, B);
tuple_codec!(A, B, C);
tuple_codec!(A, B, C, D);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_round_trip() {
        let mut out = Vec::new();
        7u32.encode(&mut out);
        let (back, used) = u32::decode(&out).unwrap();
        assert_eq!(back, 7);
        assert_eq!(used, 4);
    }

    #[test]
    fn truncated_input_is_none_not_panic() {
        let mut out = Vec::new();
        12345u64.encode(&mut out);
        for n in 0..8 {
            assert!(u64::decode(&out[..n]).is_none());
        }
    }

    #[test]
    fn string_round_trip_and_rejects_bad_utf8() {
        let mut out = Vec::new();
        "hí".to_string().encode(&mut out);
        let (back, _) = String::decode(&out).unwrap();
        assert_eq!(back, "hí");
        let bad = vec![4, 0, 0, 0, 0xff, 0xfe, 0xfd, 0xfe];
        assert!(String::decode(&bad).is_none());
    }

    #[test]
    fn length_running_past_end_is_none() {
        let bad = vec![9, 0, 0, 0, 1, 2];
        assert!(Vec::<u8>::decode(&bad).is_none());
    }

    #[test]
    fn tuples_are_declaration_order() {
        let mut out = Vec::new();
        (1u8, "hi".to_string(), 99u32).encode(&mut out);
        let (back, used) = <(u8, String, u32)>::decode(&out).unwrap();
        assert_eq!(back, (1, "hi".to_string(), 99));
        assert_eq!(used, out.len());
    }

    #[test]
    fn encoded_len_matches_encode() {
        let v = (42u32, vec![1u8, 2, 3], "hey".to_string());
        let mut out = Vec::new();
        v.encode(&mut out);
        assert_eq!(v.encoded_len(), out.len());
    }
}
