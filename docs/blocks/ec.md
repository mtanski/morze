# Erasure Coding and Re-Encoding (`morze-ec`)

`blocks/ec` provides Intel ISA-L-accelerated GF(2^8) erasure coding
(`RsCodec`, `UniformCauchyLrcCodec`, `TamoBargCodec`), 16-byte `MZEC` shard
framing, sans-IO in-place re-encoding helpers, and an offline Markov durability
calculator.

## 1. When to use

- Encoding cold sealed extents or LSM SSTable tiers for lower storage overhead
  than `r = 3` replication.
- Using `UniformCauchyLrcCodec` when single-drive rebuild traffic and tail
  latency matter more than pure MDS storage efficiency.
- Computing degraded repair plans (`plan_repair`) or modeling durability nines
  offline (`blocks/ec/src/calc.rs`).

## 2. Why This (and Not X)

- **Uniform Cauchy LRC (`ulrc:k:l:g`) vs wide Reed-Solomon-only:** Wide RS
  (for example `12+4`) achieves low overhead but must read all `k` surviving
  shards to rebuild a single failed drive. ULRC adds `l` pure-XOR local parities
  covering `k + g` symbols so any single-shard loss repairs from only its local
  group siblings, falling back to global Cauchy RS only on multi-shard failures
  in the same group.
- **Intel ISA-L 64 KiB strip-blocking vs pure-Rust GF(2^8) loops:** Keeping
  strips L2-resident and using fixed 256-slot stack pointer arrays eliminates
  per-call heap allocations while saturating SIMD throughput.
- **Borrowed slice reconstruction vs deep-copying survivors:**
  `reconstruct_missing` reads surviving `&[u8]` slices directly and allocates
  buffers only for missing shards.

## 3. Core concepts

- **Codecs (`EcCodec` trait in `blocks/ec/src/codec.rs`)**:
  - `RsCodec`: systematic Cauchy Reed-Solomon for any `(k, m)` with
    `k + m <= 255`. Any `k` shards reconstruct all `k + m`.
  - `UniformCauchyLrcCodec` (`blocks/ec/src/ulrc.rs`): `g` global Cauchy
    parities + `l` pure-XOR local parities across all `k + g` symbols.
  - `TamoBargCodec` (`blocks/ec/src/tamo_barg.rs`): Tamo-Barg LRC over GF(2^8)
    cosets.
  - `xor_parity(inputs, out)`: uses ISA-L `xor_gen` when buffers share a
    32-byte alignment offset with `2..=255` inputs (scalar fallback otherwise).
- **`MZEC` 16-byte shard framing (`blocks/ec/src/stripe.rs`)**:

  ```text
  [magic: "MZEC" (4B)][version: u8 = 1][shard_idx: u8][k: u8][m: u8][orig_len: u64 LE]
  ```

  There is no checksum field in v1; each shard payload length is
  `0` if `orig_len == 0`, else `orig_len.div_ceil(k as u64)`. Helpers include
  `encode_stripe`, `decode_stripe`, `reconstruct_missing_shards`, `pack_stripe`,
  `unpack_stripe`, `parse_shard_header`, `reconstruct_ulrc_local_shard`,
  `reconstruct_ulrc_local_strip`, and `stripe_range_shard_spans`.
- **In-place re-encoding (`blocks/ec/src/reencode.rs`)**:
  Both workflows enforce **write-before-commit, drop-after-commit** over
  `ReencodeStore` / `ReencodeMeta`:
  - `transcode_extent`: read sealed source -> write packed `MZEC` stripe ->
    atomically swap metadata -> drop old chunk replicas.
  - `add_parity_in_place`: read `D_0..D_{k-1}` -> write `P_0..P_{m-1}` ->
    atomically commit `EcStripeGroup` -> drop extra `r - 1` replicas of each `D_i`.
- **Durability calculator (`blocks/ec/src/calc.rs`)**: `calculate(scheme, topo)`
  runs a log-space birth-death Markov model over `FaultLayer`s
  (`FaultKind::Permanent` / `FaultKind::Transient`).

## 4. Minimal Rust example

```rust
use morze_ec::{decode_stripe, encode_stripe, RsCodec};

let codec = RsCodec::new(4, 2)?;
let payload = b"erasure coded payload across four data shards";

let encoded = encode_stripe(&codec, payload)?;
assert_eq!(encoded.len(), 6);

// Simulate losing two shards (one data, one parity).
let mut received: Vec<Option<Vec<u8>>> = encoded.into_iter().map(Some).collect();
received[1] = None;
received[5] = None;

let recovered = decode_stripe(&codec, &received)?;
assert_eq!(recovered, payload);
# Ok::<(), morze_ec::EcError>(())
```

## 5. Key invariants & limits

- **GF(2^8) limit:** `k >= 1`, `m >= 1`, and `k + m <= 255`.
- **Allocation cap:** `encode_stripe` rejects shards larger than
  `MAX_EC_SHARD_BYTES` (64 MiB per shard).
- **No per-shard CRC in `MZEC` v1:** Integrity checks are performed by the
  storage layer (`diskio` / `snode` CRC32), not inside the 16-byte `MZEC` header.
- **Crash-safe re-encoding:** Obsolete replicas are never dropped until the
  metadata swap or `EcStripeGroup` commit succeeds, allowing idempotent retry
  after a mid-flight failure.
