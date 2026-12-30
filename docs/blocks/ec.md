# Erasure Coding and Re-Encoding (`morze-ec`)

`blocks/ec` provides Intel ISA-L-accelerated GF(2^8) erasure coding
(`RsCodec`, `UniformCauchyLrcCodec`, and `TamoBargCodec`), 16-byte `MZEC` shard
framing, sans-IO in-place re-encoding helpers, and an offline Markov durability
calculator.

## Description

`morze-ec` encodes cold sealed extents and LSM SSTable tiers with lower storage
overhead than `r = 3` replication. When single-drive rebuild traffic and tail
latency are prioritized over pure MDS storage efficiency,
`UniformCauchyLrcCodec` (`ulrc:k:l:g`) adds `l` pure-XOR local parities over
`k + g` symbols so that any single-shard loss can be repaired from its local
group siblings rather than reading all `k` surviving shards. The crate also
computes degraded repair plans (`plan_repair`) and models durability offline
(`blocks/ec/src/calc.rs`).

ISA-L strip-blocking keeps 64 KiB strips resident in L2 cache using fixed
256-slot stack pointer arrays, avoiding per-call heap allocations during
encoding and decoding.

### Codecs

The `EcCodec` trait in `blocks/ec/src/codec.rs` is implemented by:

- `RsCodec`: systematic Cauchy Reed-Solomon for any `(k, m)` satisfying
  `k + m <= 255`. Any `k` shards reconstruct all `k + m` shards.
- `UniformCauchyLrcCodec` (`blocks/ec/src/ulrc.rs`): `g` global Cauchy parities
  and `l` pure-XOR local parities across all `k + g` symbols.

`xor_parity(inputs, out)` dispatches to ISA-L `xor_gen` when buffers share a
32-byte alignment offset with `2..=255` inputs, and falls back to a scalar loop
otherwise. `reconstruct_missing` reads surviving `&[u8]` slices directly and
allocates output buffers only for missing shards.

### `MZEC` Shard Framing

`blocks/ec/src/stripe.rs` defines the 16-byte `MZEC` shard header:

```text
[magic: "MZEC" (4B)][version: u8 = 1][shard_idx: u8][k: u8][m: u8][orig_len: u64 LE]
```

Version 1 does not include a checksum field. Each shard payload length is `0`
if `orig_len == 0`, or `orig_len.div_ceil(k as u64)` otherwise. The module
exports `encode_stripe`, `decode_stripe`, `reconstruct_missing_shards`,
`pack_stripe`, `unpack_stripe`, `parse_shard_header`,
`reconstruct_ulrc_local_shard`, `reconstruct_ulrc_local_strip`, and
`stripe_range_shard_spans`.

### In-Place Re-Encoding

`blocks/ec/src/reencode.rs` implements two workflows over `ReencodeStore` and
`ReencodeMeta`. Both enforce write-before-commit and drop-after-commit ordering:

- `transcode_extent` reads the sealed source, writes the packed `MZEC` stripe,
  atomically swaps metadata, and then drops the old chunk replicas.
- `add_parity_in_place` reads `D_0..D_{k-1}`, writes `P_0..P_{m-1}`, atomically
  commits `EcStripeGroup`, and then drops the extra `r - 1` replicas of each
  `D_i`.

### Durability Calculator

`calculate(scheme, topo)` in `blocks/ec/src/calc.rs` evaluates a log-space
birth-death Markov model over `FaultLayer` entries (`FaultKind::Permanent` and
`FaultKind::Transient`).

## Examples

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

## Notes

- **GF(2^8) limit:** `k >= 1`, `m >= 1`, and `k + m <= 255`.
- **Allocation cap:** `encode_stripe` rejects shards larger than
  `MAX_EC_SHARD_BYTES` (64 MiB per shard).
- **No per-shard CRC in `MZEC` v1:** Integrity verification is performed by the
  storage layer (`diskio` or `snode` CRC32), not inside the 16-byte `MZEC`
  header.
- **Crash-safe re-encoding:** Obsolete replicas are not dropped until the
  metadata swap or `EcStripeGroup` commit succeeds, allowing idempotent retry
  after a mid-flight failure.

## See Also

[shared-blocks.md](shared-blocks.md), [diskio.md](diskio.md),
[placement.md](placement.md)
