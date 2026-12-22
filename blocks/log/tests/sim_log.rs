use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};

use cnode::{ChunkId, PoolId, ProtectionSpec};
use morze_log::{
    AppendOutcome, LogChunkStore, LogConfig, LogError, LogManifest, LogManifestStore, LogReader,
    LogWriter,
};

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn range(&mut self, upper: u64) -> u64 {
        self.next_u64() % upper
    }
}

#[derive(Default)]
struct SimChunk {
    data: Vec<u8>,
    sealed: bool,
    sealed_epoch: u64,
}

#[derive(Default)]
struct SimChunkStore {
    chunks: BTreeMap<(PoolId, ChunkId), SimChunk>,
    degraded_appends: VecDeque<bool>,
    deleted: Vec<(PoolId, ChunkId)>,
    append_calls: usize,
    seal_calls: usize,
    get_range_calls: Cell<usize>,
}

impl SimChunkStore {
    fn inject_raw_tail(&mut self, pool_id: PoolId, chunk_id: ChunkId, bytes: &[u8]) {
        let chunk = self.chunks.entry((pool_id, chunk_id)).or_default();
        chunk.data.extend_from_slice(bytes);
    }

    fn flip_byte(&mut self, pool_id: PoolId, chunk_id: ChunkId, offset: usize) {
        let chunk = self.chunks.get_mut(&(pool_id, chunk_id)).expect("chunk exists");
        chunk.data[offset] ^= 0xA5;
    }

    fn has_chunk(&self, pool_id: PoolId, chunk_id: ChunkId) -> bool {
        self.chunks.contains_key(&(pool_id, chunk_id))
    }
}

impl LogChunkStore for SimChunkStore {
    fn append_chunk(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        expected_offset: u64,
        data: &[u8],
    ) -> Result<AppendOutcome, LogError> {
        self.append_calls += 1;
        let chunk = self.chunks.entry((pool_id, chunk_id)).or_default();
        if chunk.sealed {
            return Err(LogError::Sealed);
        }
        let actual = chunk.data.len() as u64;
        if actual != expected_offset {
            return Err(LogError::OffsetMismatch {
                expected: expected_offset,
                actual,
            });
        }
        chunk.data.extend_from_slice(data);
        let degraded = self.degraded_appends.pop_front().unwrap_or(false);
        Ok(AppendOutcome {
            new_len: chunk.data.len() as u64,
            degraded,
        })
    }

    fn seal_chunk(
        &mut self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        epoch: u64,
    ) -> Result<u64, LogError> {
        self.seal_calls += 1;
        let chunk = self.chunks.entry((pool_id, chunk_id)).or_default();
        if chunk.sealed && epoch < chunk.sealed_epoch {
            return Err(LogError::StaleEpoch {
                expected: chunk.sealed_epoch,
                actual: epoch,
            });
        }
        chunk.sealed = true;
        chunk.sealed_epoch = epoch;
        Ok(chunk.data.len() as u64)
    }

    fn get_range(
        &self,
        pool_id: PoolId,
        chunk_id: ChunkId,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>, LogError> {
        self.get_range_calls.set(self.get_range_calls.get() + 1);
        let Some(chunk) = self.chunks.get(&(pool_id, chunk_id)) else {
            return Ok(Vec::new());
        };
        let start = offset as usize;
        if start >= chunk.data.len() {
            return Ok(Vec::new());
        }
        let end = start.saturating_add(len).min(chunk.data.len());
        Ok(chunk.data[start..end].to_vec())
    }

    fn delete_chunk(&mut self, pool_id: PoolId, chunk_id: ChunkId) -> Result<(), LogError> {
        self.chunks.remove(&(pool_id, chunk_id));
        self.deleted.push((pool_id, chunk_id));
        Ok(())
    }
}

struct Lease {
    owner: u64,
    expires_at_ms: u64,
}

#[derive(Default)]
struct SimManifestStore {
    epoch: u64,
    leases: BTreeMap<String, Lease>,
    manifests: BTreeMap<String, LogManifest>,
    fail_next_cas: Option<LogError>,
    cas_calls: usize,
    load_calls: Cell<usize>,
}

impl LogManifestStore for SimManifestStore {
    fn acquire_epoch(
        &mut self,
        log_name: &str,
        owner_id: u64,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<u64, LogError> {
        if let Some(lease) = self.leases.get(log_name) {
            if lease.owner != owner_id && lease.expires_at_ms > now_ms {
                return Err(LogError::LeaseHeld {
                    owner: lease.owner,
                    expires_at_ms: lease.expires_at_ms,
                });
            }
        }
        self.epoch += 1;
        self.leases.insert(
            log_name.to_owned(),
            Lease {
                owner: owner_id,
                expires_at_ms: now_ms.saturating_add(ttl_ms),
            },
        );
        Ok(self.epoch)
    }

    fn load_manifest(&self, log_name: &str) -> Result<Option<LogManifest>, LogError> {
        self.load_calls.set(self.load_calls.get() + 1);
        Ok(self.manifests.get(log_name).cloned())
    }

    fn cas_manifest(
        &mut self,
        expected_epoch: u64,
        manifest: &LogManifest,
    ) -> Result<(), LogError> {
        self.cas_calls += 1;
        if let Some(err) = self.fail_next_cas.take() {
            return Err(err);
        }
        if expected_epoch != self.epoch {
            return Err(LogError::StaleEpoch {
                expected: self.epoch,
                actual: expected_epoch,
            });
        }
        self.manifests
            .insert(manifest.log_name.clone(), manifest.clone());
        Ok(())
    }
}

fn test_cfg(max_segment_bytes: u64, max_rpc_bytes: usize) -> LogConfig {
    LogConfig {
        pool_id: 7,
        protection: ProtectionSpec::Replicate { n: 3, w: 2 },
        max_segment_bytes,
        max_rpc_bytes,
    }
}

#[test]
fn multi_seed_sim_matches_oracle() {
    for seed in [1u64, 42, 1337, 0xDEAD_BEEF, 999_999] {
        let mut rng = Rng(seed);
        let mut ms = SimManifestStore::default();
        let mut cs = SimChunkStore::default();
        let cfg = test_cfg(1024, 180);

        let mut writer = LogWriter::open("wal-sim", 1, cfg.clone(), 5_000, 100, &mut ms, &mut cs)
            .expect("open writer");
        let mut oracle: Vec<(u64, Vec<u8>)> = Vec::new();
        let mut reader = LogReader::open("wal-sim", 128, &ms).expect("open reader");

        for step in 0..80 {
            match rng.range(10) {
                0..=4 => {
                    let len = rng.range(240) as usize;
                    let payload: Vec<u8> = (0..len).map(|i| ((seed as usize + step + i) & 0xFF) as u8).collect();
                    let seg_count_before = writer.manifest().segments.len();
                    let cas_before = ms.cas_calls;
                    let lsn = writer.append(&payload, &mut ms, &mut cs).expect("append");
                    if writer.manifest().segments.len() == seg_count_before {
                        assert_eq!(ms.cas_calls, cas_before, "steady-state append must do 0 manifest RPCs");
                    }
                    oracle.push((lsn, payload));
                }
                5..=7 => {
                    let n = (rng.range(5) + 1) as usize;
                    let payloads: Vec<Vec<u8>> = (0..n)
                        .map(|j| {
                            let len = rng.range(140) as usize;
                            (0..len)
                                .map(|i| ((seed as usize + step * 7 + j + i) & 0xFF) as u8)
                                .collect()
                        })
                        .collect();
                    let refs: Vec<&[u8]> = payloads.iter().map(|p| p.as_slice()).collect();
                    let (first, last) = writer
                        .append_batch(&refs, &mut ms, &mut cs)
                        .expect("append_batch");
                    assert_eq!(last - first + 1, n as u64);
                    for (idx, p) in payloads.into_iter().enumerate() {
                        oracle.push((first + idx as u64, p));
                    }
                }
                8 => {
                    if let Some(&(first_lsn, _)) = oracle.first() {
                        let trim_to = first_lsn + rng.range(12);
                        writer
                            .trim_before(trim_to, &mut ms, &mut cs)
                            .expect("trim_before");
                        let trimmed_floor = writer.manifest().trimmed_lsn;
                        // Segments strictly before trim_to are dropped, but records inside a
                        // partially-trimmed segment remain readable until that segment seals & trims.
                        let min_retained = writer
                            .manifest()
                            .segments
                            .first()
                            .map(|s| s.start_lsn)
                            .unwrap_or(trimmed_floor);
                        oracle.retain(|(lsn, _)| *lsn >= min_retained);
                    }
                }
                _ => {
                    reader.refresh(&ms).expect("refresh");
                    if let Some(&(first_lsn, _)) = oracle.first() {
                        let start = first_lsn + rng.range(oracle.len().max(1) as u64);
                        let trimmed_lsn = reader.manifest().map(|m| m.trimmed_lsn).unwrap_or(0);
                        let load_before = ms.load_calls.get();
                        if start < trimmed_lsn {
                            let err = reader.read_from(start, usize::MAX, &cs).unwrap_err();
                            assert_eq!(
                                err,
                                LogError::Trimmed {
                                    requested: start,
                                    trimmed_lsn,
                                }
                            );
                            assert_eq!(ms.load_calls.get(), load_before, "read_from must do 0 metadata RPCs");
                        } else {
                            let recs = reader.read_from(start, usize::MAX, &cs).expect("read_from");
                            assert_eq!(ms.load_calls.get(), load_before, "read_from must do 0 metadata RPCs");
                            let expected: Vec<(u64, Vec<u8>)> = oracle
                                .iter()
                                .filter(|(lsn, _)| *lsn >= start)
                                .cloned()
                                .collect();
                            let actual: Vec<(u64, Vec<u8>)> =
                                recs.into_iter().map(|r| (r.lsn, r.payload)).collect();
                            assert_eq!(actual, expected, "mismatch on seed={seed} step={step}");
                        }
                    }
                }
            }
        }

        let final_manifest = writer.close(&mut ms, &mut cs).expect("close");
        reader.refresh(&ms).expect("final refresh");
        let start = final_manifest
            .segments
            .first()
            .map(|s| s.start_lsn.max(final_manifest.trimmed_lsn))
            .unwrap_or(final_manifest.trimmed_lsn);
        let recs = reader.read_from(start, usize::MAX, &cs).expect("final read");
        let actual: Vec<(u64, Vec<u8>)> = recs.into_iter().map(|r| (r.lsn, r.payload)).collect();
        let expected: Vec<(u64, Vec<u8>)> = oracle
            .into_iter()
            .filter(|(lsn, _)| *lsn >= start)
            .collect();
        assert_eq!(actual, expected, "final mismatch on seed={seed}");
    }
}

#[test]
fn zombie_writer_fenced_by_seal_and_stale_epoch() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(64 * 1024, 1024);

    let mut zombie = LogWriter::open("fenced", 1, cfg.clone(), 1_000, 0, &mut ms, &mut cs)
        .expect("open zombie");
    assert_eq!(zombie.append(b"r0", &mut ms, &mut cs).unwrap(), 0);

    // Before lease expiry, another owner is rejected.
    let err = match LogWriter::open("fenced", 2, cfg.clone(), 1_000, 500, &mut ms, &mut cs) {
        Ok(_) => panic!("expected LeaseHeld"),
        Err(e) => e,
    };
    assert!(matches!(err, LogError::LeaseHeld { owner: 1, .. }));

    // After expiry, new writer acquires a higher epoch and seals zombie's active segment.
    let mut active = LogWriter::open("fenced", 2, cfg, 1_000, 2_000, &mut ms, &mut cs)
        .expect("open new writer");
    assert!(active.epoch() > zombie.epoch());
    assert_eq!(active.append(b"r1", &mut ms, &mut cs).unwrap(), 1);

    // Zombie append fails with Sealed (OP_POOL_SEAL fencing).
    let err = zombie.append(b"stale-write", &mut ms, &mut cs).unwrap_err();
    assert_eq!(err, LogError::Sealed);

    // Zombie manifest CAS fails with StaleEpoch.
    let err = zombie.close(&mut ms, &mut cs).unwrap_err();
    assert!(matches!(err, LogError::StaleEpoch { .. }));

    // Reader sees only the valid records.
    let reader = LogReader::open("fenced", 1024, &ms).unwrap();
    let recs = reader.read_from(0, 10, &cs).unwrap();
    let payloads: Vec<&[u8]> = recs.iter().map(|r| r.payload.as_slice()).collect();
    assert_eq!(payloads, vec![b"r0".as_slice(), b"r1".as_slice()]);
}

#[test]
fn degraded_w2_rollover_emits_repair_hint_without_data_loss() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(64 * 1024, 4096);

    let mut writer = LogWriter::open("degraded", 1, cfg, 5_000, 0, &mut ms, &mut cs).unwrap();
    let seg0_chunk = writer.manifest().segments[0].chunk_id;
    assert_eq!(writer.append(b"healthy-0", &mut ms, &mut cs).unwrap(), 0);

    cs.degraded_appends.push_back(true);
    assert_eq!(writer.append(b"degraded-1", &mut ms, &mut cs).unwrap(), 1);

    let hints = writer.drain_repair_hints();
    assert_eq!(hints.len(), 1);
    assert_eq!(hints[0].pool_id, 7);
    assert_eq!(hints[0].chunk_id, seg0_chunk);
    assert_eq!(writer.manifest().segments.len(), 2);
    assert!(writer.manifest().segments[0].sealed);
    assert!(!writer.manifest().segments[1].sealed);

    assert_eq!(writer.append(b"healthy-2", &mut ms, &mut cs).unwrap(), 2);
    writer.close(&mut ms, &mut cs).unwrap();

    let reader = LogReader::open("degraded", 4096, &ms).unwrap();
    let recs = reader.read_from(0, 10, &cs).unwrap();
    let got: Vec<(u64, &[u8])> = recs
        .iter()
        .map(|r| (r.lsn, r.payload.as_slice()))
        .collect();
    assert_eq!(
        got,
        vec![
            (0, b"healthy-0".as_slice()),
            (1, b"degraded-1".as_slice()),
            (2, b"healthy-2".as_slice()),
        ]
    );
}

#[test]
fn torn_tail_and_corrupt_crc_recovery() {
    // Torn tail case.
    {
        let mut ms = SimManifestStore::default();
        let mut cs = SimChunkStore::default();
        let cfg = test_cfg(64 * 1024, 4096);

        let writer = LogWriter::open("torn", 1, cfg.clone(), 1_000, 0, &mut ms, &mut cs).unwrap();
        let chunk_id = writer.manifest().segments[0].chunk_id;
        let mut writer = writer;
        assert_eq!(writer.append(b"good-0", &mut ms, &mut cs).unwrap(), 0);
        assert_eq!(writer.append(b"good-1", &mut ms, &mut cs).unwrap(), 1);
        // Simulate partial crash write on tail.
        cs.inject_raw_tail(7, chunk_id, b"MZLG\x10\x00\x00\x00partial");
        drop(writer);

        let mut recovered = LogWriter::open("torn", 2, cfg, 1_000, 2_000, &mut ms, &mut cs).unwrap();
        assert_eq!(recovered.next_lsn(), 2);
        assert_eq!(recovered.append(b"after-recovery", &mut ms, &mut cs).unwrap(), 2);
        recovered.close(&mut ms, &mut cs).unwrap();

        let reader = LogReader::open("torn", 4096, &ms).unwrap();
        let recs = reader.read_from(0, 10, &cs).unwrap();
        let got: Vec<(u64, &[u8])> = recs.iter().map(|r| (r.lsn, r.payload.as_slice())).collect();
        assert_eq!(
            got,
            vec![
                (0, b"good-0".as_slice()),
                (1, b"good-1".as_slice()),
                (2, b"after-recovery".as_slice()),
            ]
        );
    }

    // Corrupt CRC case.
    {
        let mut ms = SimManifestStore::default();
        let mut cs = SimChunkStore::default();
        let cfg = test_cfg(64 * 1024, 4096);

        let mut writer = LogWriter::open("corrupt", 1, cfg.clone(), 1_000, 0, &mut ms, &mut cs).unwrap();
        let chunk_id = writer.manifest().segments[0].chunk_id;
        assert_eq!(writer.append(b"first", &mut ms, &mut cs).unwrap(), 0);
        let after_first = writer.manifest().segments[0].byte_len as usize;
        assert_eq!(writer.append(b"second", &mut ms, &mut cs).unwrap(), 1);
        cs.flip_byte(7, chunk_id, after_first + 30);
        drop(writer);

        let mut recovered = LogWriter::open("corrupt", 2, cfg, 1_000, 2_000, &mut ms, &mut cs).unwrap();
        assert_eq!(recovered.next_lsn(), 1);
        assert_eq!(recovered.append(b"rewritten", &mut ms, &mut cs).unwrap(), 1);
        recovered.close(&mut ms, &mut cs).unwrap();

        let reader = LogReader::open("corrupt", 4096, &ms).unwrap();
        let recs = reader.read_from(0, 10, &cs).unwrap();
        let got: Vec<(u64, &[u8])> = recs.iter().map(|r| (r.lsn, r.payload.as_slice())).collect();
        assert_eq!(
            got,
            vec![(0, b"first".as_slice()), (1, b"rewritten".as_slice())]
        );
    }
}

#[test]
fn failed_cas_during_trim_before_deletes_zero_chunks() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    // Small max_segment_bytes to force rollover quickly.
    let cfg = test_cfg(64, 4096);

    let mut writer = LogWriter::open("trim-safe", 1, cfg, 5_000, 0, &mut ms, &mut cs).unwrap();
    let seg0_chunk = writer.manifest().segments[0].chunk_id;
    let payload = [0x42u8; 80];
    assert_eq!(writer.append(&payload, &mut ms, &mut cs).unwrap(), 0);
    assert_eq!(writer.append(&payload, &mut ms, &mut cs).unwrap(), 1);
    assert!(writer.manifest().segments[0].sealed);

    // Fail the CAS in trim_before -> zero chunks deleted.
    ms.fail_next_cas = Some(LogError::StaleEpoch {
        expected: 99,
        actual: writer.epoch(),
    });
    let err = writer.trim_before(1, &mut ms, &mut cs).unwrap_err();
    assert!(matches!(err, LogError::StaleEpoch { .. }));
    assert!(cs.deleted.is_empty(), "must not delete chunks when CAS fails");
    assert!(cs.has_chunk(7, seg0_chunk));
    assert_eq!(writer.manifest().trimmed_lsn, 0);

    // Once CAS succeeds, the segment is dropped and its chunk deleted.
    let dropped = writer.trim_before(1, &mut ms, &mut cs).unwrap();
    assert_eq!(dropped, 1);
    assert_eq!(cs.deleted, vec![(7, seg0_chunk)]);
    assert!(!cs.has_chunk(7, seg0_chunk));
}

#[test]
fn read_before_trimmed_lsn_returns_trimmed_error() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(64, 4096);

    let mut writer = LogWriter::open("trimmed-read", 1, cfg, 5_000, 0, &mut ms, &mut cs).unwrap();
    let payload = [0x11u8; 80];
    assert_eq!(writer.append(&payload, &mut ms, &mut cs).unwrap(), 0);
    assert_eq!(writer.append(&payload, &mut ms, &mut cs).unwrap(), 1);
    assert_eq!(writer.trim_before(1, &mut ms, &mut cs).unwrap(), 1);

    let reader = LogReader::open("trimmed-read", 4096, &ms).unwrap();
    let err = reader.read_from(0, 10, &cs).unwrap_err();
    assert_eq!(
        err,
        LogError::Trimmed {
            requested: 0,
            trimmed_lsn: 1,
        }
    );

    let recs = reader.read_from(1, 10, &cs).unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].lsn, 1);
}

#[test]
fn read_missing_sealed_segment_returns_missing_segment_error() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(64, 4096);

    let mut writer = LogWriter::open("missing-seg", 1, cfg, 5_000, 0, &mut ms, &mut cs).unwrap();
    let seg0_id = writer.manifest().segments[0].seg_id;
    let seg0_chunk = writer.manifest().segments[0].chunk_id;
    let payload = [0x22u8; 80];
    assert_eq!(writer.append(&payload, &mut ms, &mut cs).unwrap(), 0);
    assert_eq!(writer.append(&payload, &mut ms, &mut cs).unwrap(), 1);
    assert!(writer.manifest().segments[0].sealed);

    // Delete the sealed segment out from under the manifest.
    cs.delete_chunk(7, seg0_chunk).unwrap();

    let reader = LogReader::open("missing-seg", 4096, &ms).unwrap();
    let err = reader.read_from(0, 10, &cs).unwrap_err();
    assert_eq!(
        err,
        LogError::MissingSegment {
            seg_id: seg0_id,
            chunk_id: seg0_chunk,
        }
    );
}

#[test]
fn missing_prior_unsealed_segment_fails_loudly_on_open_and_read() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(64 * 1024, 4096);

    let mut writer = LogWriter::open("lost-unsealed", 1, cfg.clone(), 1_000, 0, &mut ms, &mut cs)
        .expect("open writer");
    let seg0_id = writer.manifest().segments[0].seg_id;
    let seg0_chunk = writer.manifest().segments[0].chunk_id;
    assert_eq!(writer.append(b"committed-0", &mut ms, &mut cs).unwrap(), 0);

    // Persist the updated manifest with byte_len > 0 and end_lsn = Some(0),
    // still unsealed, then delete the underlying chunk to simulate data loss.
    let persisted = writer.manifest().clone();
    assert!(!persisted.segments[0].sealed);
    assert!(persisted.segments[0].byte_len > 0);
    assert_eq!(persisted.segments[0].end_lsn, Some(0));
    ms.manifests.insert("lost-unsealed".to_owned(), persisted);
    drop(writer);
    cs.delete_chunk(7, seg0_chunk).unwrap();

    // LogReader::read_from must fail loudly with MissingSegment.
    let reader = LogReader::open("lost-unsealed", 4096, &ms).unwrap();
    let read_err = reader.read_from(0, 10, &cs).unwrap_err();
    assert_eq!(
        read_err,
        LogError::MissingSegment {
            seg_id: seg0_id,
            chunk_id: seg0_chunk,
        }
    );

    // LogWriter::open must fail loudly with MissingSegment instead of sealing empty.
    let open_err = match LogWriter::open("lost-unsealed", 2, cfg, 1_000, 2_000, &mut ms, &mut cs) {
        Ok(_) => panic!("expected MissingSegment on LogWriter::open"),
        Err(e) => e,
    };
    assert_eq!(
        open_err,
        LogError::MissingSegment {
            seg_id: seg0_id,
            chunk_id: seg0_chunk,
        }
    );
}

#[test]
fn empty_unwritten_tail_opens_and_reads_cleanly() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(64 * 1024, 4096);

    // Open a writer that never appends to its active segment (chunk never created).
    let writer = LogWriter::open("empty-tail", 1, cfg.clone(), 1_000, 0, &mut ms, &mut cs)
        .expect("open initial writer");
    let seg0_chunk = writer.manifest().segments[0].chunk_id;
    assert!(!writer.manifest().segments[0].sealed);
    assert_eq!(writer.manifest().segments[0].byte_len, 0);
    assert_eq!(writer.manifest().segments[0].end_lsn, None);
    assert!(!cs.has_chunk(7, seg0_chunk));
    drop(writer);

    // Reader treats the never-written final unsealed segment as empty.
    let reader = LogReader::open("empty-tail", 4096, &ms).unwrap();
    assert!(reader.read_from(0, 10, &cs).unwrap().is_empty());

    // A new writer after lease expiry still opens cleanly.
    let mut recovered = LogWriter::open("empty-tail", 2, cfg, 1_000, 2_000, &mut ms, &mut cs)
        .expect("open recovered writer on empty tail");
    assert_eq!(recovered.next_lsn(), 0);
    assert_eq!(recovered.append(b"first", &mut ms, &mut cs).unwrap(), 0);
    recovered.close(&mut ms, &mut cs).unwrap();

    let reader = LogReader::open("empty-tail", 4096, &ms).unwrap();
    let recs = reader.read_from(0, 10, &cs).unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].payload, b"first");
}
