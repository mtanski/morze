# `blocks/ec` Design

GF(2^8) erasure coding, `MZEC` shard framing, offline durability modeling, and
sans-IO in-place re-encoding workflows for cold disk and LSM tiers.

`blocks/ec` uses Intel ISA-L (`erasure-isa-l-sys`) as its SIMD backend for
`ec_init_tables`, `ec_encode_data`, and `xor_gen` kernels, strip-blocked in
64 KiB chunks so wide stripes stay L2-resident. ISA-L pointer arrays use fixed
256-slot stack buffers (bounded by GF(2^8)'s `k + m <= 255` limit) to avoid
per-call heap allocations on encode and decode hot paths.

## 1. `EcCodec` Trait and Codecs

`blocks/ec` defines a minimal `EcCodec` trait so callers can swap erasure coding
schemes without changing stripe framing or re-encoding logic:

- `EcScheme`: describes the scheme parameters (`Rs`, `UniformLrc`, `TamoBarg`).
- `EcCodec`:
  - `scheme() -> EcScheme`, `data_shards() -> usize`, `parity_shards() -> usize`.
  - `encode(&self, data: &[&[u8]], parity: &mut [&mut [u8]]) -> Result<(), EcError>`.
  - `reconstruct_missing(&self, shards: &[Option<&[u8]>]) -> Result<Vec<(usize, Vec<u8>)>, EcError>`:
    reads borrowed surviving slices directly without copying them and allocates
    buffers only for missing shards.
  - `reconstruct(&self, shards: &mut [Option<Vec<u8>>]) -> Result<(), EcError>`:
    default wrapper over `reconstruct_missing` that inserts recovered shards in place.
  - `plan_repair(&self, target_shard: usize, available: &[bool]) -> Option<RepairPlan>`.
- `RsCodec`: systematic Cauchy Reed-Solomon over GF(2^8) for any `(k, m)` where
  `k + m <= 255`. Data shards are stored verbatim; parity shards are computed via
  Cauchy matrix multiplication. Any `k` surviving shards suffice to reconstruct
  all `k + m` shards.
- `UniformCauchyLrcCodec` (`blocks/ec/src/ulrc.rs`): Intel ISA-L Uniform Cauchy
  LRC (`ulrc:k:l:g`) with `g` global Cauchy parities and `l` pure-XOR local
  parities uniformly folding all `k + g` symbols.
- `TamoBargCodec` (`blocks/ec/src/tamo_barg.rs`): Intel ISA-L Tamo-Barg LRC
  supporting multiplicative and additive GF(2^8) cosets.

## 2. `MZEC` 16-Byte Shard Framing

Every shard produced by `encode_stripe` / `pack_stripe` is prefixed with a
fixed 16-byte little-endian `MZEC` header (`ShardHeader`):

```text
+-----------------------+-------+-------+-------+-------+
| magic: MZEC (4B)      | ver   | idx   | k     | m     |
| bytes 0..4            | u8    | u8    | u8    | u8    |
+-----------------------+-------+-------+-------+-------+
| orig_len: u64 LE (8B)                                 |
| bytes 8..16                                           |
+-------------------------------------------------------+
```

- `magic`: ASCII bytes `MZEC` (`MZEC_MAGIC`).
- `version`: framing format version (`MZEC_VERSION`, currently `1`).
- `shard_idx`: zero-based index in `0..(k + m)`.
- `k`, `m`: data and parity shard counts for the stripe.
- `orig_len`: original unpadded payload byte length (`u64` LE); there is no
  checksum field in the v1 header. Each shard's payload length is derived as
  `ShardHeader::payload_len()` (`0` if `orig_len == 0`, otherwise
  `orig_len.div_ceil(k as u64)`).

Helpers in `blocks/ec/src/stripe.rs`: `encode_stripe`, `decode_stripe`,
`pack_stripe`, `unpack_stripe`, `parse_shard_header`, and
`reconstruct_missing_shards`. Both `decode_stripe` and
`reconstruct_missing_shards` validate headers and borrow surviving shard
payloads directly into `EcCodec::reconstruct_missing` without deep-copying
surviving shards.

`encode_stripe` enforces `MAX_EC_SHARD_BYTES` (64 MiB per shard) to bound
per-stripe memory allocations.

## 3. Local-XOR Repair (`UniformCauchyLrcCodec`, `plan_repair`, and `xor_parity`)

`EcCodec::plan_repair(target_shard, available)` decouples repair scheduling from
GF(2^8) math. For `RsCodec`, repairing any missing shard requires reading `k`
surviving shards. `UniformCauchyLrcCodec` returns a `RepairPlan` that reads only
its local-group siblings (`r_loc` shards, pure XOR) for any single missing shard
(data, global parity, or local parity), falling back to global Cauchy RS
reconstruction when two or more shards in the same group are lost.

`blocks/ec` also exposes `xor_parity(inputs, out)`, backed by Intel ISA-L's
`xor_gen` kernel (when buffers share a common 32-byte alignment offset, there
are at least two inputs, and at most 255 inputs; scalar byte-XOR fallback
otherwise), plus the ULRC helpers `reconstruct_ulrc_local_shard`,
`reconstruct_ulrc_local_strip`, and `stripe_range_shard_spans`.

## 4. In-Place Re-Encoding Workflows

Hot tiers write replicated (`r = 3`) extents/chunks for low write latency. Cold
disk and LSM tiers compact to erasure coding using two sans-IO workflows in
`blocks/ec/src/reencode.rs` backed by `ReencodeStore` and `ReencodeMeta`. Both
enforce a strict **write-before-commit, drop-after-commit** ordering so a crash
at any step leaves data durable and allows idempotent retry:

### `transcode_extent`

Re-encodes a single sealed extent (`old_chunk_id` -> `new_chunk_id`):

1. Read sealed source chunk `old_chunk_id`.
2. Encode and write the packed `MZEC` stripe under `new_chunk_id`.
3. Atomically swap metadata (`old_chunk_id -> new_chunk_id`).
4. Drop replicas of `old_chunk_id` only after step 3 commits.

### `add_parity_in_place`

Adds `m` parity chunks in place to `k` existing replicated data chunks
(`D_0..D_{k-1}`):

1. Read `D_0..D_{k-1}`.
2. Compute and write `m` parity chunks `P_0..P_{m-1}`.
3. Atomically commit the `EcStripeGroup` descriptor.
4. Drop the extra `r - 1` replicas of each `D_i` (keeping 1 replica each).

## 5. Offline Durability Calculator

`blocks/ec/src/calc.rs` provides a log-space birth-death Markov model for
estimating storage overhead, degraded read/repair amplification, permanent
durability nines, and availability nines across hierarchical and overlapping
failure-domain layers (`FaultLayer`, `FaultKind::Permanent`,
`FaultKind::Transient`).
