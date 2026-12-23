//! Double-hashing Bloom filter backed by XXH3-128 with compact binary encoding.

use std::fmt;

/// Default number of bits allocated per key (~1% false positive rate).
pub const DEFAULT_BITS_PER_KEY: usize = 10;

/// Errors returned when decoding a Bloom filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BloomError {
    /// Input buffer was shorter than required.
    Truncated,
    /// Trailing CRC32 verification failed.
    ChecksumMismatch {
        /// CRC stored in the filter trailer.
        expected: u32,
        /// Recomputed CRC32.
        actual: u32,
    },
    /// Encoded hash count or bit length was invalid.
    InvalidEncoding(&'static str),
}

impl fmt::Display for BloomError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BloomError::Truncated => write!(f, "bloom filter data truncated"),
            BloomError::ChecksumMismatch { expected, actual } => {
                write!(
                    f,
                    "bloom filter CRC32 mismatch: expected {expected:#010x}, actual {actual:#010x}"
                )
            }
            BloomError::InvalidEncoding(msg) => write!(f, "invalid bloom filter: {}", msg),
        }
    }
}

impl std::error::Error for BloomError {}

/// Immutable or incrementally constructed Bloom filter using double hashing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BloomFilter {
    bits: Vec<u8>,
    num_bits: usize,
    num_hashes: u8,
}

impl BloomFilter {
    /// Create an empty Bloom filter sized for `expected_keys` at `bits_per_key`.
    pub fn new(expected_keys: usize, bits_per_key: usize) -> Self {
        let bpk = bits_per_key.max(1);
        let raw_bits = expected_keys.saturating_mul(bpk).max(64);
        let num_bytes = raw_bits.div_ceil(8);
        let num_bits = num_bytes * 8;

        // Optimal k = (m / n) * ln(2) ~= bpk * 0.693147.
        let k = ((bpk as f64) * std::f64::consts::LN_2).round() as usize;
        let num_hashes = k.clamp(1, 30) as u8;

        Self {
            bits: vec![0u8; num_bytes],
            num_bits,
            num_hashes,
        }
    }

    /// Build a Bloom filter from an iterator of keys.
    pub fn from_keys<'a, I>(keys: I, bits_per_key: usize) -> Self
    where
        I: IntoIterator<Item = &'a [u8]>,
    {
        let collected: Vec<&'a [u8]> = keys.into_iter().collect();
        let mut filter = Self::new(collected.len(), bits_per_key);
        for key in collected {
            filter.insert(key);
        }
        filter
    }

    /// Compute the deterministic double hash `(h1, h2)` for `key`.
    #[inline]
    pub fn key_hash(key: &[u8]) -> (u64, u64) {
        double_hash(key)
    }

    /// Insert a precomputed `(h1, h2)` hash pair into the filter.
    #[inline]
    pub fn insert_hash(&mut self, h1: u64, h2: u64) {
        let m = self.num_bits as u64;
        for i in 0..(self.num_hashes as u64) {
            let bit_idx = (h1.wrapping_add(i.wrapping_mul(h2)) % m) as usize;
            self.bits[bit_idx >> 3] |= 1u8 << (bit_idx & 7);
        }
    }

    /// Insert a key into the filter.
    pub fn insert(&mut self, key: &[u8]) {
        let (h1, h2) = Self::key_hash(key);
        self.insert_hash(h1, h2);
    }

    /// Return `false` if the key is definitely absent, or `true` if it may be present.
    pub fn may_contain(&self, key: &[u8]) -> bool {
        if self.num_bits == 0 {
            return true;
        }
        let (h1, h2) = Self::key_hash(key);
        let m = self.num_bits as u64;
        for i in 0..(self.num_hashes as u64) {
            let bit_idx = (h1.wrapping_add(i.wrapping_mul(h2)) % m) as usize;
            if (self.bits[bit_idx >> 3] & (1u8 << (bit_idx & 7))) == 0 {
                return false;
            }
        }
        true
    }

    /// Number of hash probes per key.
    pub fn num_hashes(&self) -> u8 {
        self.num_hashes
    }

    /// Total bit capacity of the filter.
    pub fn num_bits(&self) -> usize {
        self.num_bits
    }

    /// Encoded byte length including the trailing CRC32.
    pub fn encoded_len(&self) -> usize {
        5 + self.bits.len() + 4
    }

    /// Encode the Bloom filter into bytes: `[k: u8][num_bits: u32 LE][bits...][crc32: u32 LE]`.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encoded_len());
        self.encode_into(&mut out);
        out
    }

    /// Append the CRC32-framed Bloom filter to `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        let start = out.len();
        out.push(self.num_hashes);
        out.extend_from_slice(&(self.num_bits as u32).to_le_bytes());
        out.extend_from_slice(&self.bits);
        let sum = crate::sstable::crc32(&out[start..]);
        out.extend_from_slice(&sum.to_le_bytes());
    }

    /// Decode and CRC32-verify a Bloom filter from bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, BloomError> {
        if bytes.len() < 9 {
            return Err(BloomError::Truncated);
        }
        let split = bytes.len() - 4;
        let payload = &bytes[..split];
        let expected = u32::from_le_bytes([
            bytes[split],
            bytes[split + 1],
            bytes[split + 2],
            bytes[split + 3],
        ]);
        let actual = crate::sstable::crc32(payload);
        if expected != actual {
            return Err(BloomError::ChecksumMismatch { expected, actual });
        }
        let num_hashes = payload[0];
        if num_hashes == 0 || num_hashes > 30 {
            return Err(BloomError::InvalidEncoding("num_hashes out of range"));
        }
        let num_bits = u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]) as usize;
        if num_bits == 0 || (num_bits & 7) != 0 {
            return Err(BloomError::InvalidEncoding(
                "num_bits must be positive multiple of 8",
            ));
        }
        let expected_bytes = num_bits / 8;
        if payload.len() != 5 + expected_bytes {
            return Err(BloomError::InvalidEncoding("bit array length mismatch"));
        }
        Ok(Self {
            bits: payload[5..].to_vec(),
            num_bits,
            num_hashes,
        })
    }
}

/// Deterministic SIMD-accelerated 128-bit double hash via XXH3.
#[inline]
fn double_hash(key: &[u8]) -> (u64, u64) {
    let h = xxhash_rust::xxh3::xxh3_128(key);
    let h1 = h as u64;
    let h2 = ((h >> 64) as u64) | 1;
    (h1, h2)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xxh3_bloom_roundtrip_and_false_positive_rate() {
        let n = 10_000usize;
        let mut filter = BloomFilter::new(n, DEFAULT_BITS_PER_KEY);
        for i in 0..n {
            let key = format!("present-{i:08}");
            filter.insert(key.as_bytes());
        }
        let decoded = BloomFilter::decode(&filter.encode()).unwrap();
        for i in 0..n {
            let key = format!("present-{i:08}");
            assert!(decoded.may_contain(key.as_bytes()));
        }
        let mut false_positives = 0usize;
        for i in 0..n {
            let key = format!("absent-{i:08}");
            if decoded.may_contain(key.as_bytes()) {
                false_positives += 1;
            }
        }
        // At 10 bits/key, expected FPR is ~0.82%; assert generous upper bound of 2.5%.
        assert!(
            false_positives * 1000 < n * 25,
            "unexpectedly high FPR: {false_positives}/{n}"
        );
    }

    #[test]
    fn bloom_decode_rejects_bit_flip_corruption() {
        let mut filter = BloomFilter::new(32, DEFAULT_BITS_PER_KEY);
        filter.insert(b"alpha");
        let encoded = filter.encode();
        assert_eq!(encoded.len(), filter.encoded_len());

        // Flip a bit in header, bitset body, and CRC trailer.
        for idx in [0, 5, encoded.len() - 1] {
            let mut corrupted = encoded.clone();
            corrupted[idx] ^= 0x01;
            assert!(
                matches!(
                    BloomFilter::decode(&corrupted),
                    Err(BloomError::ChecksumMismatch { .. })
                ),
                "expected ChecksumMismatch for bit flip at byte {idx}"
            );
        }
    }
}
