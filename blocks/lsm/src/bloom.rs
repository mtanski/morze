//! Double-hashing Bloom filter with compact binary encoding.

use std::fmt;

/// Default number of bits allocated per key (~1% false positive rate).
pub const DEFAULT_BITS_PER_KEY: usize = 10;

/// Errors returned when decoding a Bloom filter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BloomError {
    /// Input buffer was shorter than required.
    Truncated,
    /// Encoded hash count or bit length was invalid.
    InvalidEncoding(&'static str),
}

impl fmt::Display for BloomError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BloomError::Truncated => write!(f, "bloom filter data truncated"),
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

    /// Encoded byte length.
    pub fn encoded_len(&self) -> usize {
        5 + self.bits.len()
    }

    /// Encode the Bloom filter into bytes: `[k: u8][num_bits: u32 LE][bits...]`.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encoded_len());
        self.encode_into(&mut out);
        out
    }

    /// Append the encoded Bloom filter to `out`.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        out.push(self.num_hashes);
        out.extend_from_slice(&(self.num_bits as u32).to_le_bytes());
        out.extend_from_slice(&self.bits);
    }

    /// Decode a Bloom filter from bytes.
    pub fn decode(bytes: &[u8]) -> Result<Self, BloomError> {
        if bytes.len() < 5 {
            return Err(BloomError::Truncated);
        }
        let num_hashes = bytes[0];
        if num_hashes == 0 || num_hashes > 30 {
            return Err(BloomError::InvalidEncoding("num_hashes out of range"));
        }
        let num_bits = u32::from_le_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]) as usize;
        if num_bits == 0 || (num_bits & 7) != 0 {
            return Err(BloomError::InvalidEncoding("num_bits must be positive multiple of 8"));
        }
        let expected_bytes = num_bits / 8;
        if bytes.len() != 5 + expected_bytes {
            return Err(BloomError::InvalidEncoding("bit array length mismatch"));
        }
        Ok(Self {
            bits: bytes[5..].to_vec(),
            num_bits,
            num_hashes,
        })
    }
}

/// Deterministic, fast 64-bit double hash derived from two independent mixers.
#[inline]
fn double_hash(key: &[u8]) -> (u64, u64) {
    let h1 = fnv1a_64(key, 0xcbf2_9ce4_8422_2325);
    let h2 = mix64(h1 ^ 0x9e37_79b9_7f4a_7c15 ^ ((key.len() as u64).rotate_left(17)));
    let h2_odd = h2 | 1;
    (h1, h2_odd)
}

#[inline]
fn fnv1a_64(bytes: &[u8], seed: u64) -> u64 {
    let mut hash = seed;
    for &b in bytes {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    mix64(hash)
}

#[inline]
fn mix64(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    x
}
