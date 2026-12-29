# Replicated Append-Only Log (`morze-log`)

`blocks/log` implements a durable, replicated append-only log over `cnode`
manifests and `snode` segmented pool chunks. Core state transitions are pure
sans-IO Rust; production network/storage adapters sit behind the `clients`
Cargo feature.

## 1. When to use

- Building replicated WALs, metadata journals, or event streams on top of
  `snode` pool chunks with single-writer lease fencing and automatic segment
  rollover.
- Testing log recovery, torn tails, and stale-writer fencing deterministically
  in-memory by plugging mock `LogManifestStore` / `LogChunkStore` impls into
  `LogWriter` and `LogReader`.

## 2. Why This (and Not X)

- **Layered sans-IO log over shared pool chunks vs Raft per shard:** Running a
  consensus group inside every storage shard multiplies heartbeat traffic,
  thread/timer overhead, and failure-domain coupling. Separating a single
  fenced writer (`cnode` epoch lease + `OP_POOL_SEAL` quorum fencing on `snode`)
  keeps steady-state appends at zero manifest RPCs while reusing Morze's
  existing replication layer.
- **Sans-IO core vs bundled async runtime:** `LogWriter`, `LogReader`, and
  `codec` own zero threads, locks, or sockets, so callers can run them under
  fibers, sync tests, or custom `snode` adapters.

## 3. Core concepts

- **Traits and adapters (`blocks/log/src/traits.rs`, `snode_adapter.rs`)**:
  - Core depends only on `LogManifestStore` and `LogChunkStore`.
  - With `feature = "clients"`, `CnodeManifestStore` stores packed Cap'n Proto
    manifests (`blocks/log/schema/log_manifest.capnp`) guarded by lease epochs,
    and `SnodeLogStore` performs chunk append, seal, range-read, and delete RPCs.
- **Wire framing (`blocks/log/src/codec.rs`)**:
  Every record has a 28-byte little-endian header (`HEADER_LEN = 28`):

  ```text
  [magic: "MZLG" (4B)][len: u32 LE][crc32: u32 LE][epoch: u64 LE][lsn: u64 LE][payload]
  ```

  `crc32` is IEEE CRC32 over `[epoch][lsn][payload]`. Readers stop scanning a
  segment at the first invalid magic, truncated frame, or CRC mismatch.
- **Quorum seal fencing (`OP_POOL_SEAL`)**:
  1. On `LogWriter::open`, the new writer acquires a strictly higher `epoch`
     from `cnode` and issues `OP_POOL_SEAL` on any unsealed segment.
  2. Once a quorum (`W = 2` of `N = 3`) seals the chunk, replicas reject stale
     appends immediately with `CODE_SEALED`.
  3. The new writer reconciles the committed tail (bounded by
     `MAX_RECONCILE_SEGMENT_BYTES = 256 MiB`), advances `next_lsn`, and opens a
     fresh active segment.
- **Rollover and poisoning**:
  - `append_batch` pre-rolls before pushing a non-empty segment past
    `max_segment_bytes` and post-rolls after degraded writes (`W < N`) or when
    `active_offset >= max_segment_bytes`.
  - If `seal_chunk` succeeds during rollover and `cas_manifest` fails, the
    writer records the segment sealed locally and poisons itself so no future
    append can touch the sealed chunk.

## 4. Minimal Rust example

```rust
use cnode::ProtectionSpec;
use morze_log::{LogConfig, LogError, LogWriter};
# use morze_log::{LogChunkStore, LogManifestStore};

fn write_and_trim<M: LogManifestStore, C: LogChunkStore>(
    manifests: &mut M,
    chunks: &mut C,
) -> Result<(), LogError> {
    let cfg = LogConfig::new(0, ProtectionSpec::Replicate { n: 3, w: 2 });
    let mut writer = LogWriter::open("wal-main", 1, cfg, 30_000, 1_000, manifests, chunks)?;

    let first_lsn = writer.append(b"entry-1", manifests, chunks)?;
    let _range = writer.append_batch(&[b"entry-2", b"entry-3"], manifests, chunks)?;

    // Commits updated manifest FIRST, then deletes sealed segments < lsn.
    let _deleted_segs = writer.trim_before(first_lsn + 1, manifests, chunks)?;
    Ok(())
}
```

## 5. Key invariants & limits

- **Defaults:** `DEFAULT_MAX_SEGMENT_BYTES = 64 MiB`,
  `DEFAULT_MAX_RPC_BYTES = 960 KiB`,
  `MAX_RECONCILE_SEGMENT_BYTES = 256 MiB`.
- **Manifest-first GC:** `trim_before(lsn)` commits `cas_manifest` before
  deleting any underlying chunk, so a crash never leaves a live manifest
  pointing at deleted segments.
- **Fail-closed poisoning:** `commit_prepared_append` verifies active segment
  identity, offset, LSN, and acknowledged `new_len`, poisoning the writer on
  any mismatch instead of silently continuing.
- **Zero hot-path manifest RPCs:** Steady-state `append` / `append_batch` talk
  only to `snode` replicas until rollover or trim.
