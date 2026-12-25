//! Persistent `raft::Storage` implementation backed by `redb`.
//!
//! All state transitions for a single `raft::Ready` (snapshot, log conflict
//! truncation, appended entries, and `HardState`) are committed atomically in
//! one `redb` write transaction.

use std::path::Path;

use prost::Message;
use raft::eraftpb::{ConfState, Entry, HardState, Snapshot};
use raft::{Error, GetEntriesContext, RaftState, Storage, StorageError};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};

const ENTRIES: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_entries");
const META: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta");

const KEY_HARD_STATE: &str = "hard_state";
const KEY_CONF_STATE: &str = "conf_state";
const KEY_SNAPSHOT: &str = "snapshot";
const KEY_FIRST_INDEX: &str = "first_index";
const KEY_LAST_INDEX: &str = "last_index";
const KEY_PEERS: &str = "peers";

/// Persistent Raft log and metadata store backed by `redb`.
pub struct RedbRaftStorage {
    db: Database,
}

impl RedbRaftStorage {
    /// Open or create a `redb`-backed Raft storage at `path`.
    ///
    /// On a fresh database, initializes `first_index = 1` and `last_index = 0`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let db = Database::create(path).map_err(store_err)?;

        let txn = db.begin_write().map_err(store_err)?;
        {
            let _entries = txn.open_table(ENTRIES).map_err(store_err)?;
            let mut meta = txn.open_table(META).map_err(store_err)?;
            if meta.get(KEY_FIRST_INDEX).map_err(store_err)?.is_none() {
                meta.insert(KEY_FIRST_INDEX, 1u64.to_le_bytes().as_slice())
                    .map_err(store_err)?;
            }
            if meta.get(KEY_LAST_INDEX).map_err(store_err)?.is_none() {
                meta.insert(KEY_LAST_INDEX, 0u64.to_le_bytes().as_slice())
                    .map_err(store_err)?;
            }
        }
        txn.commit().map_err(store_err)?;

        Ok(Self { db })
    }

    /// Atomically persist `snapshot`, `entries`, and `hard_state` from a
    /// `raft::Ready` in a single `redb` write transaction.
    pub fn persist_ready(
        &mut self,
        hs: Option<&HardState>,
        entries: &[Entry],
        snapshot: Option<&Snapshot>,
    ) -> Result<(), Error> {
        let txn = self.db.begin_write().map_err(store_err)?;
        {
            let mut entries_tbl = txn.open_table(ENTRIES).map_err(store_err)?;
            let mut meta_tbl = txn.open_table(META).map_err(store_err)?;

            let mut last_index = read_u64(&meta_tbl, KEY_LAST_INDEX)?.unwrap_or(0);

            if let Some(snap) = snapshot {
                if !snap.is_empty() {
                    let snap_meta = snap.get_metadata();
                    let snap_index = snap_meta.index;
                    let encoded_snap = snap.encode_to_vec();
                    meta_tbl
                        .insert(KEY_SNAPSHOT, encoded_snap.as_slice())
                        .map_err(store_err)?;

                    if let Some(ref cs) = snap_meta.conf_state {
                        let encoded_cs = cs.encode_to_vec();
                        meta_tbl
                            .insert(KEY_CONF_STATE, encoded_cs.as_slice())
                            .map_err(store_err)?;
                    }

                    let new_first = snap_index + 1;
                    meta_tbl
                        .insert(KEY_FIRST_INDEX, new_first.to_le_bytes().as_slice())
                        .map_err(store_err)?;

                    last_index = last_index.max(snap_index);
                    meta_tbl
                        .insert(KEY_LAST_INDEX, last_index.to_le_bytes().as_slice())
                        .map_err(store_err)?;

                    // Delete log entries <= snap_index.
                    let to_delete: Vec<u64> = entries_tbl
                        .range(..=snap_index)
                        .map_err(store_err)?
                        .map(|res| res.map(|(k, _)| k.value()))
                        .collect::<Result<_, _>>()
                        .map_err(store_err)?;
                    for k in to_delete {
                        entries_tbl.remove(k).map_err(store_err)?;
                    }
                }
            }

            if !entries.is_empty() {
                let first_new = entries[0].index;

                // Conflict truncation: delete existing entries >= entries[0].index.
                let to_delete: Vec<u64> = entries_tbl
                    .range(first_new..)
                    .map_err(store_err)?
                    .map(|res| res.map(|(k, _)| k.value()))
                    .collect::<Result<_, _>>()
                    .map_err(store_err)?;
                for k in to_delete {
                    entries_tbl.remove(k).map_err(store_err)?;
                }

                for entry in entries {
                    let encoded = entry.encode_to_vec();
                    entries_tbl
                        .insert(entry.index, encoded.as_slice())
                        .map_err(store_err)?;
                }

                last_index = entries.last().unwrap().index;
                meta_tbl
                    .insert(KEY_LAST_INDEX, last_index.to_le_bytes().as_slice())
                    .map_err(store_err)?;
            }

            if let Some(hs) = hs {
                let encoded = hs.encode_to_vec();
                meta_tbl
                    .insert(KEY_HARD_STATE, encoded.as_slice())
                    .map_err(store_err)?;
            }
        }
        txn.commit().map_err(store_err)?;
        Ok(())
    }

    /// Atomically write a snapshot at `(index, term)` with serialized state
    /// machine `data`, update `first_index` to `index + 1`, and delete log
    /// entries `<= index`.
    pub fn create_snapshot(
        &mut self,
        index: u64,
        term: u64,
        conf_state: ConfState,
        data: Vec<u8>,
    ) -> Result<(), Error> {
        let txn = self.db.begin_write().map_err(store_err)?;
        {
            let mut entries_tbl = txn.open_table(ENTRIES).map_err(store_err)?;
            let mut meta_tbl = txn.open_table(META).map_err(store_err)?;

            let mut snap = Snapshot {
                data,
                ..Default::default()
            };
            let meta = snap.mut_metadata();
            meta.index = index;
            meta.term = term;
            meta.conf_state = Some(conf_state.clone());

            let encoded_snap = snap.encode_to_vec();
            meta_tbl
                .insert(KEY_SNAPSHOT, encoded_snap.as_slice())
                .map_err(store_err)?;

            let encoded_cs = conf_state.encode_to_vec();
            meta_tbl
                .insert(KEY_CONF_STATE, encoded_cs.as_slice())
                .map_err(store_err)?;

            let new_first = index + 1;
            meta_tbl
                .insert(KEY_FIRST_INDEX, new_first.to_le_bytes().as_slice())
                .map_err(store_err)?;

            let last_index = read_u64(&meta_tbl, KEY_LAST_INDEX)?.unwrap_or(0).max(index);
            meta_tbl
                .insert(KEY_LAST_INDEX, last_index.to_le_bytes().as_slice())
                .map_err(store_err)?;

            let to_delete: Vec<u64> = entries_tbl
                .range(..=index)
                .map_err(store_err)?
                .map(|res| res.map(|(k, _)| k.value()))
                .collect::<Result<_, _>>()
                .map_err(store_err)?;
            for k in to_delete {
                entries_tbl.remove(k).map_err(store_err)?;
            }
        }
        txn.commit().map_err(store_err)?;
        Ok(())
    }

    /// Compact log entries up to and including `compact_index`.
    ///
    /// Returns an error if no non-empty snapshot covers `compact_index`.
    pub fn compact(&mut self, compact_index: u64) -> Result<(), Error> {
        let txn = self.db.begin_write().map_err(store_err)?;
        {
            let mut entries_tbl = txn.open_table(ENTRIES).map_err(store_err)?;
            let mut meta_tbl = txn.open_table(META).map_err(store_err)?;

            let first_index = read_u64(&meta_tbl, KEY_FIRST_INDEX)?.unwrap_or(1);
            let last_index = read_u64(&meta_tbl, KEY_LAST_INDEX)?.unwrap_or(0);

            if compact_index < first_index {
                return Err(Error::Store(StorageError::Compacted));
            }
            if compact_index > last_index {
                return Err(Error::Store(StorageError::Unavailable));
            }

            let snap = match meta_tbl.get(KEY_SNAPSHOT).map_err(store_err)? {
                Some(v) => Snapshot::decode(v.value()).map_err(store_err)?,
                None => return Err(store_err_msg("cannot compact without a snapshot")),
            };
            if snap.is_empty() || snap.data.is_empty() || snap.get_metadata().index < compact_index
            {
                return Err(store_err_msg(
                    "cannot compact: no non-empty snapshot covers compact_index",
                ));
            }

            let to_delete: Vec<u64> = entries_tbl
                .range(..=compact_index)
                .map_err(store_err)?
                .map(|res| res.map(|(k, _)| k.value()))
                .collect::<Result<_, _>>()
                .map_err(store_err)?;
            for k in to_delete {
                entries_tbl.remove(k).map_err(store_err)?;
            }

            let new_first = compact_index + 1;
            meta_tbl
                .insert(KEY_FIRST_INDEX, new_first.to_le_bytes().as_slice())
                .map_err(store_err)?;
        }
        txn.commit().map_err(store_err)?;
        Ok(())
    }

    /// Persist an updated `ConfState` returned by `RawNode::apply_conf_change`.
    pub fn set_conf_state(&mut self, cs: &ConfState) -> Result<(), Error> {
        let txn = self.db.begin_write().map_err(store_err)?;
        {
            let mut meta_tbl = txn.open_table(META).map_err(store_err)?;
            let encoded_cs = cs.encode_to_vec();
            meta_tbl
                .insert(KEY_CONF_STATE, encoded_cs.as_slice())
                .map_err(store_err)?;
        }
        txn.commit().map_err(store_err)?;
        Ok(())
    }

    /// Persist the dynamic peer address map (`(node_id, addr_str)` pairs) in `META`.
    pub fn save_peers(&mut self, peers: &[(u64, String)]) -> Result<(), Error> {
        let mut buf = Vec::with_capacity(4 + peers.len() * 24);
        buf.extend_from_slice(&(peers.len() as u32).to_le_bytes());
        for (id, addr) in peers {
            buf.extend_from_slice(&id.to_le_bytes());
            buf.extend_from_slice(&(addr.len() as u32).to_le_bytes());
            buf.extend_from_slice(addr.as_bytes());
        }
        let txn = self.db.begin_write().map_err(store_err)?;
        {
            let mut meta_tbl = txn.open_table(META).map_err(store_err)?;
            meta_tbl
                .insert(KEY_PEERS, buf.as_slice())
                .map_err(store_err)?;
        }
        txn.commit().map_err(store_err)?;
        Ok(())
    }

    /// Load the persisted dynamic peer address map from `META`, if present.
    pub fn load_peers(&self) -> Result<Option<Vec<(u64, String)>>, Error> {
        let txn = self.db.begin_read().map_err(store_err)?;
        let meta_tbl = txn.open_table(META).map_err(store_err)?;
        let Some(val) = meta_tbl.get(KEY_PEERS).map_err(store_err)? else {
            return Ok(None);
        };
        let bytes = val.value();
        if bytes.len() < 4 {
            return Err(store_err_msg("corrupt peers in raft_meta"));
        }
        let count = u32::from_le_bytes(bytes[0..4].try_into().unwrap()) as usize;
        // Each entry is at least 12 bytes (8-byte node_id + 4-byte addr length).
        if count > (bytes.len() - 4) / 12 {
            return Err(store_err_msg("peers count exceeds buffer size in raft_meta"));
        }
        let mut pos = 4;
        let mut out = Vec::with_capacity(count);
        for _ in 0..count {
            if pos + 12 > bytes.len() {
                return Err(store_err_msg("truncated peers entry in raft_meta"));
            }
            let id = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
            pos += 8;
            let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;
            if pos + len > bytes.len() {
                return Err(store_err_msg("truncated peer addr in raft_meta"));
            }
            let addr = std::str::from_utf8(&bytes[pos..pos + len])
                .map_err(|_| store_err_msg("invalid utf-8 peer addr in raft_meta"))?
                .to_string();
            pos += len;
            out.push((id, addr));
        }
        Ok(Some(out))
    }

    fn read_snapshot_inner(&self) -> Result<Option<Snapshot>, Error> {
        let txn = self.db.begin_read().map_err(store_err)?;
        let meta_tbl = txn.open_table(META).map_err(store_err)?;
        let snap = match meta_tbl.get(KEY_SNAPSHOT).map_err(store_err)? {
            Some(v) => Ok(Some(Snapshot::decode(v.value()).map_err(store_err)?)),
            None => Ok(None),
        };
        snap
    }
}

impl Storage for RedbRaftStorage {
    fn initial_state(&self) -> raft::Result<RaftState> {
        let txn = self.db.begin_read().map_err(store_err)?;
        let meta_tbl = txn.open_table(META).map_err(store_err)?;

        let hard_state = match meta_tbl.get(KEY_HARD_STATE).map_err(store_err)? {
            Some(v) => HardState::decode(v.value()).map_err(store_err)?,
            None => HardState::default(),
        };
        let conf_state = match meta_tbl.get(KEY_CONF_STATE).map_err(store_err)? {
            Some(v) => ConfState::decode(v.value()).map_err(store_err)?,
            None => ConfState::default(),
        };

        Ok(RaftState {
            hard_state,
            conf_state,
        })
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        let txn = self.db.begin_read().map_err(store_err)?;
        let meta_tbl = txn.open_table(META).map_err(store_err)?;
        let first_index = read_u64(&meta_tbl, KEY_FIRST_INDEX)?.unwrap_or(1);
        let last_index = read_u64(&meta_tbl, KEY_LAST_INDEX)?.unwrap_or(0);

        if low < first_index {
            return Err(Error::Store(StorageError::Compacted));
        }
        if high > last_index + 1 {
            return Err(Error::Store(StorageError::Unavailable));
        }
        if low >= high {
            return Ok(Vec::new());
        }

        let max_size = max_size.into();
        let entries_tbl = txn.open_table(ENTRIES).map_err(store_err)?;
        let mut ents = Vec::with_capacity((high - low) as usize);
        let mut total_size: u64 = 0;
        for item in entries_tbl.range(low..high).map_err(store_err)? {
            let (_, val) = item.map_err(store_err)?;
            let entry = Entry::decode(val.value()).map_err(store_err)?;
            if let Some(limit) = max_size {
                let entry_size = entry.encoded_len() as u64;
                if !ents.is_empty() && total_size.saturating_add(entry_size) > limit {
                    break;
                }
                total_size = total_size.saturating_add(entry_size);
            }
            ents.push(entry);
        }

        raft::util::limit_size(&mut ents, max_size);
        Ok(ents)
    }

    fn term(&self, idx: u64) -> raft::Result<u64> {
        let txn = self.db.begin_read().map_err(store_err)?;
        let meta_tbl = txn.open_table(META).map_err(store_err)?;
        let first_index = read_u64(&meta_tbl, KEY_FIRST_INDEX)?.unwrap_or(1);
        let last_index = read_u64(&meta_tbl, KEY_LAST_INDEX)?.unwrap_or(0);

        if idx < first_index - 1 {
            return Err(Error::Store(StorageError::Compacted));
        }
        if idx == first_index - 1 {
            let snap_term = match meta_tbl.get(KEY_SNAPSHOT).map_err(store_err)? {
                Some(v) => Snapshot::decode(v.value())
                    .map_err(store_err)?
                    .get_metadata()
                    .term,
                None => 0,
            };
            return Ok(snap_term);
        }
        if idx > last_index {
            return Err(Error::Store(StorageError::Unavailable));
        }

        let entries_tbl = txn.open_table(ENTRIES).map_err(store_err)?;
        let res = match entries_tbl.get(idx).map_err(store_err)? {
            Some(v) => {
                let entry = Entry::decode(v.value()).map_err(store_err)?;
                Ok(entry.term)
            }
            None => Err(Error::Store(StorageError::Unavailable)),
        };
        res
    }

    fn first_index(&self) -> raft::Result<u64> {
        let txn = self.db.begin_read().map_err(store_err)?;
        let meta_tbl = txn.open_table(META).map_err(store_err)?;
        Ok(read_u64(&meta_tbl, KEY_FIRST_INDEX)?.unwrap_or(1))
    }

    fn last_index(&self) -> raft::Result<u64> {
        let txn = self.db.begin_read().map_err(store_err)?;
        let meta_tbl = txn.open_table(META).map_err(store_err)?;
        Ok(read_u64(&meta_tbl, KEY_LAST_INDEX)?.unwrap_or(0))
    }

    fn snapshot(&self, request_index: u64, _to: u64) -> raft::Result<Snapshot> {
        let snap = self.read_snapshot_inner()?.unwrap_or_default();
        if snap.get_metadata().index >= request_index {
            Ok(snap)
        } else {
            Err(Error::Store(StorageError::SnapshotTemporarilyUnavailable))
        }
    }
}

fn read_u64(table: &impl ReadableTable<&'static str, &'static [u8]>, key: &str) -> Result<Option<u64>, Error> {
    match table.get(key).map_err(store_err)? {
        Some(v) => {
            let bytes: [u8; 8] = v
                .value()
                .try_into()
                .map_err(|_| store_err_msg("corrupt u64 in raft_meta"))?;
            Ok(Some(u64::from_le_bytes(bytes)))
        }
        None => Ok(None),
    }
}

fn store_err(e: impl std::error::Error + Send + Sync + 'static) -> Error {
    Error::Store(StorageError::Other(Box::new(e)))
}

fn store_err_msg(msg: &'static str) -> Error {
    Error::Store(StorageError::Other(msg.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_db_path(name: &str) -> PathBuf {
        let id = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "morze_raft_store_test_{name}_{}_{id}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir.join("raft.redb")
    }

    fn make_entry(index: u64, term: u64, data: &[u8]) -> Entry {
        Entry {
            index,
            term,
            data: data.to_vec(),
            ..Default::default()
        }
    }

    #[test]
    fn atomic_hard_state_and_entries_reopen_recovery() {
        let path = temp_db_path("atomic_reopen");
        {
            let mut store = RedbRaftStorage::open(&path).unwrap();
            assert_eq!(store.first_index().unwrap(), 1);
            assert_eq!(store.last_index().unwrap(), 0);

            let hs = HardState {
                term: 3,
                vote: 1,
                commit: 2,
            };
            let entries = vec![
                make_entry(1, 1, b"a"),
                make_entry(2, 2, b"b"),
                make_entry(3, 3, b"c"),
            ];
            store.persist_ready(Some(&hs), &entries, None).unwrap();
        }

        // Reopen and verify all persisted state matches.
        let store = RedbRaftStorage::open(&path).unwrap();
        let initial = store.initial_state().unwrap();
        assert_eq!(initial.hard_state.term, 3);
        assert_eq!(initial.hard_state.vote, 1);
        assert_eq!(initial.hard_state.commit, 2);
        assert_eq!(store.first_index().unwrap(), 1);
        assert_eq!(store.last_index().unwrap(), 3);
        assert_eq!(store.term(1).unwrap(), 1);
        assert_eq!(store.term(2).unwrap(), 2);
        assert_eq!(store.term(3).unwrap(), 3);

        let ents = store
            .entries(1, 4, None, GetEntriesContext::empty(false))
            .unwrap();
        assert_eq!(ents.len(), 3);
        assert_eq!(ents[0].data, b"a");
        assert_eq!(ents[1].data, b"b");
        assert_eq!(ents[2].data, b"c");

        // Verify max_size limits returned entries.
        let limited = store
            .entries(1, 4, Some(1), GetEntriesContext::empty(false))
            .unwrap();
        assert_eq!(limited.len(), 1);

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn conflict_truncation_replaces_tail() {
        let path = temp_db_path("conflict_truncation");
        let mut store = RedbRaftStorage::open(&path).unwrap();

        let initial = vec![
            make_entry(1, 1, b"e1"),
            make_entry(2, 1, b"old2"),
            make_entry(3, 1, b"old3"),
            make_entry(4, 1, b"old4"),
        ];
        store.persist_ready(None, &initial, None).unwrap();
        assert_eq!(store.last_index().unwrap(), 4);

        // Overwrite starting at index 2 with a shorter branch.
        let replacement = vec![make_entry(2, 2, b"new2"), make_entry(3, 2, b"new3")];
        store.persist_ready(None, &replacement, None).unwrap();

        assert_eq!(store.last_index().unwrap(), 3);
        assert_eq!(store.term(1).unwrap(), 1);
        assert_eq!(store.term(2).unwrap(), 2);
        assert_eq!(store.term(3).unwrap(), 2);
        assert!(matches!(
            store.term(4),
            Err(Error::Store(StorageError::Unavailable))
        ));

        let ents = store
            .entries(1, 4, None, GetEntriesContext::empty(false))
            .unwrap();
        assert_eq!(ents.len(), 3);
        assert_eq!(ents[0].data, b"e1");
        assert_eq!(ents[1].data, b"new2");
        assert_eq!(ents[2].data, b"new3");

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn snapshot_and_compaction() {
        let path = temp_db_path("snapshot_compact");
        let mut store = RedbRaftStorage::open(&path).unwrap();

        let entries = vec![
            make_entry(1, 1, b"e1"),
            make_entry(2, 1, b"e2"),
            make_entry(3, 2, b"e3"),
            make_entry(4, 2, b"e4"),
            make_entry(5, 2, b"e5"),
        ];
        store.persist_ready(None, &entries, None).unwrap();

        // Compacting without a covering snapshot must fail.
        assert!(store.compact(2).is_err());

        // Create a real snapshot at index 2, term 1.
        store
            .create_snapshot(
                2,
                1,
                ConfState {
                    voters: vec![1, 2, 3],
                    ..Default::default()
                },
                b"snap-2".to_vec(),
            )
            .unwrap();
        assert_eq!(store.first_index().unwrap(), 3);
        assert_eq!(store.last_index().unwrap(), 5);
        assert!(matches!(
            store.term(1),
            Err(Error::Store(StorageError::Compacted))
        ));
        assert_eq!(store.term(2).unwrap(), 1);
        assert!(matches!(
            store.entries(2, 4, None, GetEntriesContext::empty(false)),
            Err(Error::Store(StorageError::Compacted))
        ));

        // Apply a snapshot at index 4, term 2.
        let mut snap = Snapshot {
            data: b"snap-payload".to_vec(),
            ..Default::default()
        };
        let meta = snap.mut_metadata();
        meta.index = 4;
        meta.term = 2;
        meta.conf_state = Some(ConfState {
            voters: vec![1, 2, 3],
            ..Default::default()
        });
        store.persist_ready(None, &[], Some(&snap)).unwrap();

        assert_eq!(store.first_index().unwrap(), 5);
        assert_eq!(store.last_index().unwrap(), 5);
        assert_eq!(store.term(4).unwrap(), 2);
        assert_eq!(store.initial_state().unwrap().conf_state.voters, vec![1, 2, 3]);
        assert_eq!(store.snapshot(4, 0).unwrap().data, b"snap-payload");

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn raw_node_single_node_election_propose_commit_reopen() {
        let path = temp_db_path("raw_node");
        let logger = slog::Logger::root(slog::Discard, slog::o!());

        let mut cfg = raft::Config::new(1);
        cfg.election_tick = 10;
        cfg.heartbeat_tick = 3;
        cfg.validate().unwrap();

        let store = RedbRaftStorage::open(&path).unwrap();
        // Bootstrap single-node conf_state into storage.
        let mut snap = Snapshot::default();
        snap.mut_metadata().conf_state = Some(ConfState {
            voters: vec![1],
            ..Default::default()
        });
        // Persist initial conf_state via RawNode bootstrap by storing a snapshot at index 1 or directly via a write.
        {
            let txn = store.db.begin_write().unwrap();
            {
                let mut meta_tbl = txn.open_table(META).unwrap();
                let cs = ConfState {
                    voters: vec![1],
                    ..Default::default()
                };
                meta_tbl
                    .insert(KEY_CONF_STATE, cs.encode_to_vec().as_slice())
                    .unwrap();
            }
            txn.commit().unwrap();
        }

        let mut node = raft::RawNode::new(&cfg, store, &logger).unwrap();
        node.campaign().unwrap();

        let mut committed = Vec::new();
        let drain_ready = |node: &mut raft::RawNode<RedbRaftStorage>,
                           committed: &mut Vec<Vec<u8>>| {
            if !node.has_ready() {
                return;
            }
            let mut ready = node.ready();
            node.mut_store()
                .persist_ready(
                    ready.hs(),
                    ready.entries(),
                    if ready.snapshot().is_empty() {
                        None
                    } else {
                        Some(ready.snapshot())
                    },
                )
                .unwrap();
            for e in ready.take_committed_entries() {
                if !e.data.is_empty() {
                    committed.push(e.data);
                }
            }
            let mut light_rd = node.advance(ready);
            if let Some(commit) = light_rd.commit_index() {
                let mut hs = node.store().initial_state().unwrap().hard_state;
                hs.commit = commit;
                node.mut_store().persist_ready(Some(&hs), &[], None).unwrap();
            }
            for e in light_rd.take_committed_entries() {
                if !e.data.is_empty() {
                    committed.push(e.data);
                }
            }
            node.advance_apply();
        };

        // Complete election.
        drain_ready(&mut node, &mut committed);
        assert_eq!(node.raft.state, raft::StateRole::Leader);

        // Propose and commit a command.
        node.propose(vec![], b"set-pool-1".to_vec()).unwrap();
        drain_ready(&mut node, &mut committed);
        assert_eq!(committed, vec![b"set-pool-1".to_vec()]);

        let saved_term = node.raft.term;
        let saved_commit = node.raft.raft_log.committed;
        drop(node);

        // Reopen and verify HardState and committed entry survived.
        let reopened = RedbRaftStorage::open(&path).unwrap();
        let initial = reopened.initial_state().unwrap();
        assert_eq!(initial.hard_state.term, saved_term);
        assert_eq!(initial.hard_state.commit, saved_commit);
        assert_eq!(reopened.last_index().unwrap(), saved_commit);

        let ents = reopened
            .entries(
                saved_commit,
                saved_commit + 1,
                None,
                GetEntriesContext::empty(false),
            )
            .unwrap();
        assert_eq!(ents.len(), 1);
        assert_eq!(ents[0].data, b"set-pool-1");

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn set_conf_state_and_peers_survive_reopen() {
        let path = temp_db_path("conf_state_peers");
        {
            let mut store = RedbRaftStorage::open(&path).unwrap();
            assert_eq!(store.load_peers().unwrap(), None);

            let cs = ConfState {
                voters: vec![1, 2, 4],
                ..Default::default()
            };
            store.set_conf_state(&cs).unwrap();

            let peers = vec![
                (1, "127.0.0.1:7001".to_string()),
                (2, "127.0.0.1:7002".to_string()),
                (4, "127.0.0.1:7004".to_string()),
            ];
            store.save_peers(&peers).unwrap();
        }

        let reopened = RedbRaftStorage::open(&path).unwrap();
        assert_eq!(
            reopened.initial_state().unwrap().conf_state.voters,
            vec![1, 2, 4]
        );
        assert_eq!(
            reopened.load_peers().unwrap(),
            Some(vec![
                (1, "127.0.0.1:7001".to_string()),
                (2, "127.0.0.1:7002".to_string()),
                (4, "127.0.0.1:7004".to_string()),
            ])
        );

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }
}
