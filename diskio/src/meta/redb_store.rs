//! `redb 5` implementation of [`MetaStore`].
//!
//! Tables:
//! - `CHUNKS`: `[u8; 16] -> [u8; 48]` (`ChunkId -> ChunkMeta`)
//! - `SEG_ENTRIES`: `(u32, u32, [u8; 16]) -> ()` (secondary index ordered by `(seg, rel_offset, id)`)
//! - `SEGMENTS`: `u32 -> [u8; 32]` (`seg -> SegmentMeta`)
//! - `STATE`: `&str -> u64` (`"max_seq" -> max_seq`)
//!
//! Every [`MetaStore::commit_batch`] updates all 4 tables atomically in a single
//! `redb::WriteTransaction`.

use std::io;

use redb::{
    Database, Durability, ReadOnlyDatabase, ReadableDatabase, ReadableTable,
    ReadableTableMetadata, StorageBackend, TableDefinition, TableError,
};
use zerocopy::{FromBytes, IntoBytes};

use super::{
    CHUNK_FLAG_SCRUB_BAD, ChunkId, ChunkMeta, CommitDurability, MetaOp, MetaStore, SegmentMeta,
};

const CHUNKS: TableDefinition<[u8; 16], [u8; 48]> = TableDefinition::new("chunks");
const SEG_ENTRIES: TableDefinition<(u32, u32, [u8; 16]), ()> = TableDefinition::new("seg_entries");
const SEGMENTS: TableDefinition<u32, [u8; 32]> = TableDefinition::new("segments");
const STATE: TableDefinition<&str, u64> = TableDefinition::new("state");

const STATE_KEY_MAX_SEQ: &str = "max_seq";

/// Default page cache size (16 MiB) when not specified by the caller.
pub const DEFAULT_CACHE_SIZE: usize = 16 * 1024 * 1024;

enum DbHandle {
    ReadWrite(Database),
    ReadOnly(ReadOnlyDatabase),
}

impl DbHandle {
    fn begin_read(&self) -> io::Result<redb::ReadTransaction> {
        match self {
            DbHandle::ReadWrite(db) => db.begin_read().map_err(map_err),
            DbHandle::ReadOnly(db) => db.begin_read().map_err(map_err),
        }
    }

    fn begin_write(&self) -> io::Result<redb::WriteTransaction> {
        match self {
            DbHandle::ReadWrite(db) => db.begin_write().map_err(map_err),
            DbHandle::ReadOnly(_) => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "write transaction on read-only RedbMetaStore",
            )),
        }
    }
}

/// Persistent [`MetaStore`] backed by `redb 5`.
pub struct RedbMetaStore {
    db: DbHandle,
}

impl RedbMetaStore {
    /// Open an existing database or create a new one on `backend`.
    pub fn create_with_backend(backend: impl StorageBackend, cache_size: usize) -> io::Result<Self> {
        let db = Database::builder()
            .set_cache_size(cache_size)
            .create_with_backend(backend)
            .map_err(map_db_err)?;
        let store = Self {
            db: DbHandle::ReadWrite(db),
        };
        store.ensure_tables()?;
        Ok(store)
    }

    /// Open an existing database on `backend` with `redb`'s full page-checksum
    /// integrity check enabled on open.
    pub fn open_with_backend_checked(
        backend: impl StorageBackend,
        cache_size: usize,
    ) -> io::Result<Self> {
        let db = Database::builder()
            .set_cache_size(cache_size)
            .set_check_integrity_on_open(true)
            .create_with_backend(backend)
            .map_err(map_db_err)?;
        let store = Self {
            db: DbHandle::ReadWrite(db),
        };
        store.ensure_tables()?;
        Ok(store)
    }

    /// Open an existing database on `backend` in read-only mode.
    pub fn open_read_only_with_backend(
        backend: impl StorageBackend,
        cache_size: usize,
    ) -> io::Result<Self> {
        let db = Database::builder()
            .set_cache_size(cache_size)
            .open_read_only_with_backend(backend)
            .map_err(map_db_err)?;
        Ok(Self {
            db: DbHandle::ReadOnly(db),
        })
    }

    /// Open an existing database on `backend` in read-only mode with `redb`'s
    /// full page-checksum integrity check enabled on open.
    pub fn open_read_only_with_backend_checked(
        backend: impl StorageBackend,
        cache_size: usize,
    ) -> io::Result<Self> {
        let db = Database::builder()
            .set_cache_size(cache_size)
            .set_check_integrity_on_open(true)
            .open_read_only_with_backend(backend)
            .map_err(map_db_err)?;
        Ok(Self {
            db: DbHandle::ReadOnly(db),
        })
    }

    /// Open an existing database or create a new one on `backend` with
    /// [`DEFAULT_CACHE_SIZE`].
    pub fn open_with_backend(backend: impl StorageBackend) -> io::Result<Self> {
        Self::create_with_backend(backend, DEFAULT_CACHE_SIZE)
    }

    /// Expose a reference to the underlying `redb::Database` when opened
    /// read-write.
    pub fn database(&self) -> Option<&Database> {
        match &self.db {
            DbHandle::ReadWrite(db) => Some(db),
            DbHandle::ReadOnly(_) => None,
        }
    }

    /// Ensure all 4 schema tables exist. If any table is missing, create them
    /// in a single immediate write transaction.
    fn ensure_tables(&self) -> io::Result<()> {
        let needs_init = {
            let rtx = self.db.begin_read()?;
            matches!(rtx.open_table(CHUNKS), Err(TableError::TableDoesNotExist(_)))
                || matches!(
                    rtx.open_table(SEG_ENTRIES),
                    Err(TableError::TableDoesNotExist(_))
                )
                || matches!(
                    rtx.open_table(SEGMENTS),
                    Err(TableError::TableDoesNotExist(_))
                )
                || matches!(rtx.open_table(STATE), Err(TableError::TableDoesNotExist(_)))
        };
        if !needs_init {
            return Ok(());
        }

        let mut wtx = self.db.begin_write()?;
        wtx.set_durability(Durability::Immediate).map_err(map_err)?;
        {
            let _ = wtx.open_table(CHUNKS).map_err(map_err)?;
            let _ = wtx.open_table(SEG_ENTRIES).map_err(map_err)?;
            let _ = wtx.open_table(SEGMENTS).map_err(map_err)?;
            let mut state = wtx.open_table(STATE).map_err(map_err)?;
            if state.get(STATE_KEY_MAX_SEQ).map_err(map_err)?.is_none() {
                state.insert(STATE_KEY_MAX_SEQ, 0u64).map_err(map_err)?;
            }
        }
        wtx.commit().map_err(map_err)?;
        Ok(())
    }

    /// Atomically apply `ops` and update segment header fields
    /// `(seg, state, gen, tail, scrub_cursor)` in the same write transaction,
    /// preserving the exact `live_bytes` and `live_count` maintained by `ops`.
    pub fn commit_batch_with_tails(
        &self,
        ops: &[MetaOp],
        seg_updates: &[(u32, u8, u32, u32, u32)],
        durability: CommitDurability,
    ) -> io::Result<()> {
        let mut wtx = self.db.begin_write()?;
        wtx.set_durability(match durability {
            CommitDurability::Immediate => Durability::Immediate,
            CommitDurability::Deferred => Durability::None,
        })
        .map_err(map_err)?;

        {
            let mut chunks = wtx.open_table(CHUNKS).map_err(map_err)?;
            let mut seg_entries = wtx.open_table(SEG_ENTRIES).map_err(map_err)?;
            let mut segments = wtx.open_table(SEGMENTS).map_err(map_err)?;
            let mut state = wtx.open_table(STATE).map_err(map_err)?;

            let mut max_seq = state
                .get(STATE_KEY_MAX_SEQ)
                .map_err(map_err)?
                .map(|v| v.value())
                .unwrap_or(0);
            let orig_max_seq = max_seq;

            for op in ops {
                match *op {
                    MetaOp::Put { id, meta } => {
                        if let Some(old_raw) = chunks.insert(id, encode_chunk(&meta)).map_err(map_err)? {
                            let old = decode_chunk(&old_raw.value())?;
                            seg_entries
                                .remove((old.segment, old.rel_offset, id))
                                .map_err(map_err)?;
                            adjust_segment_counts(&mut segments, old.segment, -(i64::from(old.len)), -1)?;
                        }
                        seg_entries
                            .insert((meta.segment, meta.rel_offset, id), ())
                            .map_err(map_err)?;
                        adjust_segment_counts(&mut segments, meta.segment, i64::from(meta.len), 1)?;
                        if meta.seq > max_seq {
                            max_seq = meta.seq;
                        }
                    }
                    MetaOp::Delete { id } => {
                        if let Some(old_raw) = chunks.remove(id).map_err(map_err)? {
                            let old = decode_chunk(&old_raw.value())?;
                            seg_entries
                                .remove((old.segment, old.rel_offset, id))
                                .map_err(map_err)?;
                            adjust_segment_counts(&mut segments, old.segment, -(i64::from(old.len)), -1)?;
                        }
                    }
                    MetaOp::MoveIfMatches {
                        id,
                        expected_seg,
                        expected_seq,
                        new_meta,
                    } => {
                        let current = chunks
                            .get(id)
                            .map_err(map_err)?
                            .map(|v| decode_chunk(&v.value()))
                            .transpose()?;
                        if let Some(old) = current {
                            if old.segment == expected_seg && old.seq == expected_seq {
                                seg_entries
                                    .remove((old.segment, old.rel_offset, id))
                                    .map_err(map_err)?;
                                adjust_segment_counts(
                                    &mut segments,
                                    old.segment,
                                    -(i64::from(old.len)),
                                    -1,
                                )?;
                                chunks.insert(id, encode_chunk(&new_meta)).map_err(map_err)?;
                                seg_entries
                                    .insert((new_meta.segment, new_meta.rel_offset, id), ())
                                    .map_err(map_err)?;
                                adjust_segment_counts(
                                    &mut segments,
                                    new_meta.segment,
                                    i64::from(new_meta.len),
                                    1,
                                )?;
                                if new_meta.seq > max_seq {
                                    max_seq = new_meta.seq;
                                }
                            }
                        }
                    }
                    MetaOp::SetScrubBad { id } => {
                        let current = chunks
                            .get(id)
                            .map_err(map_err)?
                            .map(|v| decode_chunk(&v.value()))
                            .transpose()?;
                        if let Some(mut meta) = current {
                            meta.flags |= CHUNK_FLAG_SCRUB_BAD;
                            chunks.insert(id, encode_chunk(&meta)).map_err(map_err)?;
                        }
                    }
                    MetaOp::SetSegment { seg, meta } => {
                        segments.insert(seg, encode_segment(&meta)).map_err(map_err)?;
                    }
                }
            }

            for &(seg, st, gen, tail, scrub_cursor) in seg_updates {
                let mut meta = match segments.get(seg).map_err(map_err)? {
                    Some(v) => decode_segment(&v.value())?,
                    None => SegmentMeta::default(),
                };
                meta.state = st;
                meta.gen = gen;
                meta.tail = tail;
                meta.scrub_cursor = scrub_cursor;
                segments.insert(seg, encode_segment(&meta)).map_err(map_err)?;
            }

            if max_seq != orig_max_seq {
                state.insert(STATE_KEY_MAX_SEQ, max_seq).map_err(map_err)?;
            }
        }

        wtx.commit().map_err(map_err)?;
        Ok(())
    }

    /// Verify internal invariants between `CHUNKS`, `SEG_ENTRIES`, and
    /// `SEGMENTS`:
    /// - `CHUNKS.len() == SEG_ENTRIES.len()`
    /// - Every chunk in `CHUNKS` has its exact `(seg, rel_offset, id)` in `SEG_ENTRIES`
    /// - Every segment's `live_bytes` and `live_count` match the sum of chunks in `CHUNKS`
    #[cfg(test)]
    pub(crate) fn verify_invariants(&self) -> io::Result<()> {
        use std::collections::BTreeMap;

        let rtx = self.db.begin_read()?;
        let chunks = rtx.open_table(CHUNKS).map_err(map_err)?;
        let seg_entries = rtx.open_table(SEG_ENTRIES).map_err(map_err)?;
        let segments = rtx.open_table(SEGMENTS).map_err(map_err)?;

        let chunk_count = chunks.len().map_err(map_err)?;
        let entry_count = seg_entries.len().map_err(map_err)?;
        if chunk_count != entry_count {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("CHUNKS ({chunk_count}) != SEG_ENTRIES ({entry_count})"),
            ));
        }

        let mut expected_seg: BTreeMap<u32, (u64, u64)> = BTreeMap::new();
        for item in chunks.iter().map_err(map_err)? {
            let (k, v) = item.map_err(map_err)?;
            let id = k.value();
            let meta = decode_chunk(&v.value())?;
            let present = seg_entries
                .get((meta.segment, meta.rel_offset, id))
                .map_err(map_err)?
                .is_some();
            if !present {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "missing SEG_ENTRIES for chunk id={id:?} seg={} rel={}",
                        meta.segment, meta.rel_offset
                    ),
                ));
            }
            let e = expected_seg.entry(meta.segment).or_insert((0, 0));
            e.0 += u64::from(meta.len);
            e.1 += 1;
        }

        for item in segments.iter().map_err(map_err)? {
            let (k, v) = item.map_err(map_err)?;
            let seg = k.value();
            let meta = decode_segment(&v.value())?;
            let (exp_bytes, exp_count) = expected_seg.remove(&seg).unwrap_or((0, 0));
            if meta.live_bytes != exp_bytes || meta.live_count != exp_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "segment {seg} mismatch: got (bytes={}, count={}) expected (bytes={exp_bytes}, count={exp_count})",
                        meta.live_bytes, meta.live_count
                    ),
                ));
            }
        }
        if let Some((seg, (exp_bytes, exp_count))) = expected_seg.into_iter().next() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "missing SEGMENTS row for seg {seg} with expected (bytes={exp_bytes}, count={exp_count})"
                ),
            ));
        }
        Ok(())
    }
}

impl MetaStore for RedbMetaStore {
    fn get(&self, id: &ChunkId) -> io::Result<Option<ChunkMeta>> {
        let rtx = self.db.begin_read()?;
        let chunks = match rtx.open_table(CHUNKS) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(map_err(e)),
        };
        let val = chunks.get(*id).map_err(map_err)?;
        match val {
            Some(v) => Ok(Some(decode_chunk(&v.value())?)),
            None => Ok(None),
        }
    }

    fn list_ids(&self) -> io::Result<Vec<ChunkId>> {
        let rtx = self.db.begin_read()?;
        let chunks = match rtx.open_table(CHUNKS) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(map_err(e)),
        };
        let mut out = Vec::with_capacity(chunks.len().map_err(map_err)? as usize);
        for item in chunks.iter().map_err(map_err)? {
            let (k, _) = item.map_err(map_err)?;
            out.push(k.value());
        }
        Ok(out)
    }

    fn scan_segment(
        &self,
        seg: u32,
        from_rel_offset: u32,
        limit: usize,
    ) -> io::Result<Vec<(ChunkId, ChunkMeta)>> {
        self.scan_segment_from(seg, from_rel_offset, [0u8; 16], limit)
    }

    fn scan_segment_from(
        &self,
        seg: u32,
        from_rel_offset: u32,
        from_id: ChunkId,
        limit: usize,
    ) -> io::Result<Vec<(ChunkId, ChunkMeta)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let rtx = self.db.begin_read()?;
        let seg_entries = match rtx.open_table(SEG_ENTRIES) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(map_err(e)),
        };
        let chunks = match rtx.open_table(CHUNKS) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(map_err(e)),
        };

        let start = (seg, from_rel_offset, from_id);
        let end = (seg, u32::MAX, [u8::MAX; 16]);
        let mut out = Vec::new();
        for item in seg_entries.range(start..=end).map_err(map_err)? {
            if out.len() >= limit {
                break;
            }
            let (k, _) = item.map_err(map_err)?;
            let (_s, _rel, id) = k.value();
            let raw = chunks.get(id).map_err(map_err)?.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("SEG_ENTRIES references missing chunk {id:?} in seg {seg}"),
                )
            })?;
            out.push((id, decode_chunk(&raw.value())?));
        }
        Ok(out)
    }

    fn load_segments(&self) -> io::Result<Vec<(u32, SegmentMeta)>> {
        let rtx = self.db.begin_read()?;
        let segments = match rtx.open_table(SEGMENTS) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(map_err(e)),
        };
        let mut out = Vec::with_capacity(segments.len().map_err(map_err)? as usize);
        for item in segments.iter().map_err(map_err)? {
            let (k, v) = item.map_err(map_err)?;
            out.push((k.value(), decode_segment(&v.value())?));
        }
        Ok(out)
    }

    fn commit_batch(&self, ops: &[MetaOp], durability: CommitDurability) -> io::Result<()> {
        self.commit_batch_with_tails(ops, &[], durability)
    }

    fn sync(&self) -> io::Result<()> {
        // In redb 5, Durability::None commits are persisted by a subsequent
        // Durability::Immediate commit.
        let mut wtx = self.db.begin_write()?;
        wtx.set_durability(Durability::Immediate).map_err(map_err)?;
        wtx.commit().map_err(map_err)?;
        Ok(())
    }

    fn max_seq(&self) -> io::Result<u64> {
        let rtx = self.db.begin_read()?;
        let state = match rtx.open_table(STATE) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(0),
            Err(e) => return Err(map_err(e)),
        };
        let val = state.get(STATE_KEY_MAX_SEQ).map_err(map_err)?;
        Ok(val.map(|v| v.value()).unwrap_or(0))
    }

    fn chunk_count(&self) -> io::Result<u64> {
        let rtx = self.db.begin_read()?;
        let chunks = match rtx.open_table(CHUNKS) {
            Ok(t) => t,
            Err(TableError::TableDoesNotExist(_)) => return Ok(0),
            Err(e) => return Err(map_err(e)),
        };
        chunks.len().map_err(map_err)
    }
}

fn adjust_segment_counts(
    segments: &mut redb::Table<u32, [u8; 32]>,
    seg: u32,
    bytes_delta: i64,
    count_delta: i64,
) -> io::Result<()> {
    let mut meta = match segments.get(seg).map_err(map_err)? {
        Some(v) => decode_segment(&v.value())?,
        None => SegmentMeta::default(),
    };
    meta.live_bytes = if bytes_delta >= 0 {
        meta.live_bytes.checked_add(bytes_delta as u64)
    } else {
        meta.live_bytes.checked_sub(bytes_delta.unsigned_abs())
    }
    .ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("segment {seg} live_bytes overflow/underflow (cur={}, delta={bytes_delta})", meta.live_bytes),
        )
    })?;
    meta.live_count = if count_delta >= 0 {
        meta.live_count.checked_add(count_delta as u64)
    } else {
        meta.live_count.checked_sub(count_delta.unsigned_abs())
    }
    .ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("segment {seg} live_count overflow/underflow (cur={}, delta={count_delta})", meta.live_count),
        )
    })?;
    segments.insert(seg, encode_segment(&meta)).map_err(map_err)?;
    Ok(())
}

fn encode_chunk(meta: &ChunkMeta) -> [u8; 48] {
    meta.as_bytes()
        .try_into()
        .expect("ChunkMeta is guaranteed 48 bytes")
}

fn decode_chunk(raw: &[u8; 48]) -> io::Result<ChunkMeta> {
    ChunkMeta::read_from_bytes(raw).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("corrupt ChunkMeta bytes: {e}"),
        )
    })
}

fn encode_segment(meta: &SegmentMeta) -> [u8; 32] {
    meta.as_bytes()
        .try_into()
        .expect("SegmentMeta is guaranteed 32 bytes")
}

fn decode_segment(raw: &[u8; 32]) -> io::Result<SegmentMeta> {
    SegmentMeta::read_from_bytes(raw).map_err(|e| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("corrupt SegmentMeta bytes: {e}"),
        )
    })
}

fn map_err(err: impl std::error::Error + Send + Sync + 'static) -> io::Error {
    io::Error::other(err)
}

fn map_db_err(err: redb::DatabaseError) -> io::Error {
    io::Error::other(err)
}
