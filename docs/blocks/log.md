# `blocks/log` Design

Durable, replicated append-only log built on `cnode` pool placement and `snode`
segmented pool chunks.

## 1. Layered Architecture

`blocks/log` separates pure log state transitions from network/storage adapters:

- **Core (sans-IO):** [`LogWriter`](../../blocks/log/src/writer.rs),
  [`LogReader`](../../blocks/log/src/reader.rs), and
  [`codec`](../../blocks/log/src/codec.rs). Zero threads, zero locks, zero
  async runtime. All I/O goes through [`LogManifestStore`] and [`LogChunkStore`]
  in [`traits.rs`](../../blocks/log/src/traits.rs).
- **Production adapters (`clients` feature):**
  [`CnodeManifestStore`](../../blocks/log/src/snode_adapter.rs) stores packed
  Cap'n Proto manifests (`blocks/log/schema/log_manifest.capnp`) in `cnode` KV
  guarded by lease epochs, while
  [`SnodeLogStore`](../../blocks/log/src/snode_adapter.rs) appends, seals,
  range-reads, and deletes chunks directly on `snode`.

## 2. Wire Framing

Every record appended to a log segment uses a fixed 28-byte little-endian header
followed by raw payload bytes:

```text
+---------------+---------------+---------------+---------------+---------------+---------------+
| magic: MZLG   | len: u32 LE   | crc32: u32 LE | epoch: u64 LE | lsn: u64 LE   | payload       |
| (4 bytes)     | (4 bytes)     | (4 bytes)     | (8 bytes)     | (8 bytes)     | (`len` bytes) |
+---------------+---------------+---------------+---------------+---------------+---------------+
```

- `magic`: ASCII bytes `0x4D, 0x5A, 0x4C, 0x47` (`MZLG`).
- `len`: byte length of `payload` only (excludes the 28-byte header).
- `crc32`: IEEE CRC32 over `[epoch][lsn][payload]`.
- `epoch`: strictly monotonic writer epoch assigned during takeover.
- `lsn`: strictly monotonic log sequence number within the log stream.

Manifests use packed Cap'n Proto (`schema/log_manifest.capnp`) with bounded
segment list decoding. Readers stop scanning a segment at the first invalid
magic, truncated frame, or CRC mismatch.

## 3. Quorum Seal Fencing (`OP_POOL_SEAL`)

1. A new writer acquires the next strictly higher `epoch` from `cnode` and
   issues `OP_POOL_SEAL` on any unsealed segment.
2. Once a quorum (`W=2` of `N=3`) acknowledges `OP_POOL_SEAL`, replicas reject
   subsequent appends from a stale writer with `CODE_SEALED` immediately.
3. The new writer reconciles the committed prefix (bounded by
   `MAX_RECONCILE_SEGMENT_BYTES = 256 MiB`), advances `next_lsn`, and opens a
   fresh active segment at the new `epoch`.

## 4. Rollover & Poisoning Discipline

- `append_batch` pre-rolls to a new segment before pushing a non-empty segment
  past `max_segment_bytes`, and post-rolls after degraded writes (`W < N`) or
  when `active_offset >= max_segment_bytes`.
- If `seal_chunk` succeeds during `roll_segment` and `cas_manifest` subsequently
  fails, the segment is recorded as sealed locally and the writer is marked
  poisoned so no subsequent append or `try_prepare_append` can write to the
  sealed chunk.
- `commit_prepared_append` validates active segment identity, offset, LSN, and
  acknowledged `new_len`, poisoning the writer on mismatch.

## 5. Manifest-First GC (`trim_before`)

`trim_before(lsn)` commits the updated manifest **first**, removing sealed
segments whose `end_lsn < lsn`, and only deletes underlying chunks after
`cas_manifest` succeeds.
