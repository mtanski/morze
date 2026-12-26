# Storage and Wire Formats

All on-disk and wire formats validate magic bytes, version numbers, field
bounds, and CRC32 checksums before allocating payload buffers.

## `MZMF` v2 Manifest

- **Magic:** `MZMF` (4 bytes)
- **Version:** `2` (`u16` LE)
- **Checksum:** trailing CRC32 over the manifest payload
- **Limits:** `MAX_KEY_BYTES = 64 KiB`, `MAX_CFS = 1024`, `MAX_LEVELS = 64`,
  `MAX_SSTS_PER_LEVEL = 65_536`

Multi-CF manifest tracking per-CF, per-level `SstMeta` records:

- `sst_id: u64`, `chunk_id: u64` + `chunk_id_hi: u64` (combined 128-bit ID via `chunk_id_128()`)
- `level: u32`, `size_bytes: u64`, `num_entries: u64`
- `min_key`, `max_key`
- `footer_off`, `index_off`, `index_len`, `bloom_off`, `bloom_len`
- **v2 fields:**
  - `clamp_low: Option<Vec<u8>>` (inclusive lower split bound)
  - `clamp_high: Option<Vec<u8>>` (exclusive upper split bound)
  - `shared: bool` (true when shared between split siblings)
  - `tombstone_count: u64` (drives `tombstone_compaction_ratio` triggers)
  - `pool_id: u32` (per-level storage pool tiering; default `0`)

## `MZST` v2 SSTable

- **Magic:** `MZST` (4 bytes)
- **Version:** `2` (`u16` LE)
- **Footer size:** `64` bytes (`SST_FOOTER_SIZE`)
- **Default block size:** `16 KiB` (`DEFAULT_BLOCK_SIZE`)
- **Restart interval:** `16` keys (`RESTART_INTERVAL`)
- **Max decompressed block:** `64 MiB` (`MAX_DECOMPRESSED_BLOCK_BYTES`)

Block layout and features:

- Prefix-delta key encoding with unsigned LEB128 varints and restart points
  every 16 keys for binary search within a block.
- Per-block framing: `[codec: u8][uncomp_len: u32 LE][body...][crc32: u32 LE]`.
  `CompressionCodec::None` (`0`), `CompressionCodec::Lz4` (`1`), or optional
  `CompressionCodec::Zstd` (`2`, behind `morze-lsm` `zstd` feature, defaulting
  to `LsmConfig::l2_compression` for L2+ levels). Non-shrinking blocks fall
  back to `None`, and Zstd builds without the `zstd` feature fall back to LZ4
  on encode and return `InvalidEncoding` when decoding tag `2`. Zstd decode
  streams via `.take(uncomp_len + 1)` and LZ4 checks a compression-ratio bound
  before pre-allocating.
- Flat zero-copy `SstBlock` backed by `Arc<[u8]>` data and `Arc<[u32]>` restart
  offsets (no per-entry heap allocations).
- Shortest-separator keys in `SstIndex`.
- Per-SST Bloom filter (`bits_per_key` configurable via `lsm.bits_per_key`).

## `memcomparable` Key Encoding

Order-preserving bytewise encoding matching SQLite storage-class order
(`crates/turso-lsm/src/memcmp.rs`):

| Tag | Type | Encoding |
| --- | --- | --- |
| `0x00` | `NULL` | No payload |
| `0x01` | Numeric (`i64`/`f64`) | Sub-tag (`-Inf`, neg finite, zero, pos finite, `+Inf`), biased exponent (`EXP_BIAS = 2048`), full `i64` mantissa precision; negative values bitwise-inverted |
| `0x02` | `TEXT` | Binary or ASCII-lowercased (`COLLATE NOCASE`), `0x00` escaped as `0x00 0xFF`, terminated by `0x00 0x01` |
| `0x03` | `BLOB` | `0x00` escaped as `0x00 0xFF`, terminated by `0x00 0x01` |

- **`DESC` inversion:** every encoded byte (tag, payload, terminator) is
  bitwise-inverted (`b ^ 0xFF`), preserving prefix-freeness and reversing
  lexicographic order.
- **Compact `i64` (`encode_i64_compact` / `decode_i64_compact`):**
  order-preserving varint matching `i64::cmp` across `i64::MIN..=i64::MAX`:
  - `0x38..=0x3F`: values `< -64` (`len = 0x40 - tag` trailing bytes)
  - `0x40..=0x7F`: `-64..=-1` (1 byte: `(0x80 + v) as u8`)
  - `0x80..=0xBF`: `0..=63` (1 byte: `(0x80 + v) as u8`)
  - `0xC0..=0xC7`: values `>= 64` (`len = (tag - 0xC0) + 1` trailing bytes)
- **Compact `BOOLEAN` (`encode_bool` / `decode_bool`):**
  single byte: `0x00` (`false`), `0x01` (`true`).

## `MDBC` v2 WAL Framing

Commit batches written to `morze-log` (`crates/turso-lsm/src/wal.rs`):

- **Magic:** `MDBC` (4 bytes)
- **Version:** `2` (`u16` LE)
- **Header (36 bytes):**
  `magic(4) | version(2) | flags(2) | request_id(8) | tx_seq(8) | rows_affected(8) | op_count(4)`
  - Low-byte flags: `FLAG_HAS_OUTBOX_ROWS` (`1 << 0`), `FLAG_DDL_BARRIER` (`1 << 1`)
  - High-byte `response_kind` (`(flags & 0xFF00) >> 8`): `0` (`Exec`),
    `1` (`ExecBatch`), `2` (`TxCommit`); values `> 2` are rejected on both
    encode and decode.
  - Embedded `request_id`, `tx_seq`, `rows_affected`, and `response_kind`
    populate the idempotency dedupe table on recovery replay with the exact
    original response variant.
- **Operations:** `Put` (`tag = 1`, `cf_id`, `key`, `val`), `Delete` (`tag = 2`,
  `cf_id`, `key`), `DropCf` (`tag = 3`, `cf_id`).
- **Limits:** `MAX_OP_COUNT = 1_000_000`, `MAX_KEY_LEN = 64 KiB`,
  `MAX_VAL_LEN = 16 MiB`.
- **Trailer:** CRC32 (4 bytes LE) over header + ops.
- **Zero-copy decode & replay:** `decode_batch_ref` validates CRC32, version,
  and all op boundaries in pass 1 before allocating borrowed `WalOpRef` views
  in pass 2. Crash recovery skips frames with `tx_seq <= checkpoint_lsn` and
  can ignore a single corrupt/truncated tail frame.

## `morzedb_rpc.capnp` Summary

Schema: `proto/morzedb_rpc.capnp`. Regenerate Rust bindings with
`./scripts/gen-capnp.sh` after any edit.

`RpcRequest` envelope fields:

- `protocolVersion @15 :UInt16`
- `deadlineMs @16 :UInt64`
- `authToken @17 :Data`

Request/response RPC variants:

| RPC | Purpose |
| --- | --- |
| `exec` | Single SQL write with `shardId`, `routeEpoch`, `requestId`, `params` |
| `query` | Parameterized SQL read with optional `limit` and `cursor` |
| `execBatch` | Atomic batch of `BatchStmt` entries in one commit (`results`, `txSeq`) |
| `txBegin` / `txStep` / `txCommit` / `txRollback` | Short-TTL interactive transaction with `SavepointOp` (`begin`, `release`, `rollbackTo`) |
| `ddl` | Execute DDL on a table group |
| `split` | Trigger `SPLIT AT` on a shard |
| `compact` | Trigger compaction (`hasCfId`/`cfId`, `forceRewriteClamped`, `major`) |
| `scanRange` | Raw KV range scan `[lowKey, highKey)` with `limit` |
| `skipScanPrefixes` | Distinct prefix scan of length `prefixLen` starting at `startKey` |
| `outboxApply` | Deliver ordered `OutboxEntry` batch to target shard |
| `queryOutbox` | Inspect `pendingCount`, `maxOutboxSeq`, and `OutboxWatermark` list |
| `drain` | Drain shards with `timeoutMs` (`drainedShards`, `ok`) |
| `tempPin` | Pin a chunk/target hash for `ttlMs` |
| `syncRoutes` | Delta-sync `ShardRouteInfo` and `TableGroupInfo` since `sinceRouteEpoch` |
| `health` | Node ID, shard count, uptime, status |

`ErrorCode` variants: `ok`, `staleEpoch`, `notOwner`, `leaseLost`,
`shardSplitting`, `txExpired`, `overloaded`, `invalidArgument`, `sqlError`,
`ioError`, `unauthenticated`, `permissionDenied`, `dataCorruption`.
