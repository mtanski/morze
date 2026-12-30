# Replicated Append-Only Log (`morze-log`)

`blocks/log` implements a durable, replicated append-only log over `cnode`
manifests and `snode` segmented pool chunks. Its core state transitions are
pure sans-IO Rust with no threads, locks, or sockets; production network and
storage adapters are enabled by the `clients` Cargo feature.

## Description

`morze-log` backs replicated WALs, metadata journals, and event streams on top
of `snode` pool chunks with single-writer lease fencing and automatic segment
rollover. A single fenced writer holds a `cnode` epoch lease and fences stale
writers on `snode` via `OP_POOL_SEAL` quorum sealing, avoiding per-shard
heartbeat traffic and issuing no manifest RPCs during steady-state appends.

Callers can test log recovery, torn tails, and stale-writer fencing
deterministically in memory by supplying mock `LogManifestStore` and
`LogChunkStore` implementations to `LogWriter` and `LogReader`.

### Traits and Adapters

The core engine in `blocks/log/src/traits.rs` depends only on
`LogManifestStore` and `LogChunkStore`. With `feature = "clients"` enabled
(`blocks/log/src/snode_adapter.rs`), `CnodeManifestStore` stores packed Cap'n
Proto manifests (`blocks/log/schema/log_manifest.capnp`) guarded by lease
epochs, and `SnodeLogStore` executes chunk append, seal, range-read, and delete
RPCs.

### Wire Framing

Every record encoded by `blocks/log/src/codec.rs` begins with a 28-byte
little-endian header (`HEADER_LEN = 28`):

```text
[magic: "MZLG" (4B)][len: u32 LE][crc32: u32 LE][epoch: u64 LE][lsn: u64 LE][payload]
```

`crc32` is the IEEE CRC32 over `[epoch][lsn][payload]`. Readers stop scanning a
segment at the first invalid magic, truncated frame, or CRC mismatch.

### Quorum Seal Fencing (`OP_POOL_SEAL`)

1. On `LogWriter::open`, the new writer acquires a strictly higher `epoch` from
   `cnode` and issues `OP_POOL_SEAL` on any unsealed segment.
2. Once a quorum (`W = 2` of `N = 3`) seals the chunk, replicas reject stale
   appends with `CODE_SEALED`.
3. The new writer reconciles the committed tail (bounded by
   `MAX_RECONCILE_SEGMENT_BYTES = 256 MiB`), advances `next_lsn`, and opens a
   new active segment.

### Rollover and Poisoning

`append_batch` pre-rolls before pushing a nonempty segment past
`max_segment_bytes`, and post-rolls after degraded writes (`W < N`) or when
`active_offset >= max_segment_bytes`. If `seal_chunk` succeeds during rollover
and the subsequent `cas_manifest` fails, the writer records the segment as
sealed locally and poisons itself so that no future append can touch the sealed
chunk.

## Examples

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

    // Commits updated manifest first, then deletes sealed segments < lsn.
    let _deleted_segs = writer.trim_before(first_lsn + 1, manifests, chunks)?;
    Ok(())
}
```

## Notes

- **Defaults:** `DEFAULT_MAX_SEGMENT_BYTES = 64 MiB`,
  `DEFAULT_MAX_RPC_BYTES = 960 KiB`, and
  `MAX_RECONCILE_SEGMENT_BYTES = 256 MiB`.
- **Manifest-first garbage collection:** `trim_before(lsn)` commits
  `cas_manifest` before deleting any underlying chunk, so a crash never leaves
  a live manifest pointing at deleted segments.
- **Fail-closed poisoning:** `commit_prepared_append` verifies the active
  segment identity, offset, LSN, and acknowledged `new_len`, poisoning the
  writer on any mismatch.
- **Steady-state RPCs:** Steady-state `append` and `append_batch` calls contact
  only `snode` replicas; manifest RPCs occur only on rollover or trim.

## See Also

[shared-blocks.md](shared-blocks.md), [mdb.md](mdb.md), [lsm.md](lsm.md)
