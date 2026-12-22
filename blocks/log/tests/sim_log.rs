use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};

use cnode::{ChunkId, PoolId, ProtectionSpec};
use morze_log::{
    AppendOutcome, LogChunkStore, LogConfig, LogError, LogManifest, LogManifestStore, LogReader,
    LogWriter, MAX_RECONCILE_SEGMENT_BYTES,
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
    override_sealed_len: Option<u64>,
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
        let chunk = self.chunks.get_mut(&(pool_id, chunk_id)).unwrap();
        chunk.data[offset] ^= 0xFF;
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
        if !chunk.sealed {
            chunk.sealed = true;
            chunk.sealed_epoch = epoch;
        }
        Ok(chunk.override_sealed_len.unwrap_or(chunk.data.len() as u64))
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
            return Err(LogError::MissingSegment {
                seg_id: 0,
                chunk_id,
            });
        };
        let start = offset as usize;
        if start >= chunk.data.len() {
            return Ok(Vec::new());
        }
        let end = (start + len).min(chunk.data.len());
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
                    let payload: Vec<u8> = (0..len)
                        .map(|i| ((seed as usize + step + i) & 0xFF) as u8)
                        .collect();
                    let seg_count_before = writer.manifest().segments.len();
                    let cas_before = ms.cas_calls;
                    let lsn = writer.append(&payload, &mut ms, &mut cs).expect("append");
                    if writer.manifest().segments.len() == seg_count_before {
                        assert_eq!(
                            ms.cas_calls, cas_before,
                            "steady-state append must do 0 manifest RPCs"
                        );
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
                            assert_eq!(
                                ms.load_calls.get(),
                                load_before,
                                "read_from must do 0 metadata RPCs"
                            );
                        } else {
                            let recs = reader.read_from(start, usize::MAX, &cs).expect("read_from");
                            assert_eq!(
                                ms.load_calls.get(),
                                load_before,
                                "read_from must do 0 metadata RPCs"
                            );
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

    let err = match LogWriter::open("fenced", 2, cfg.clone(), 1_000, 500, &mut ms, &mut cs) {
        Ok(_) => panic!("expected LeaseHeld"),
        Err(e) => e,
    };
    assert!(matches!(err, LogError::LeaseHeld { owner: 1, .. }));

    let mut active = LogWriter::open("fenced", 2, cfg, 1_000, 2_000, &mut ms, &mut cs)
        .expect("open new writer");
    assert!(active.epoch() > zombie.epoch());
    assert_eq!(active.append(b"r1", &mut ms, &mut cs).unwrap(), 1);

    let err = zombie.append(b"stale-write", &mut ms, &mut cs).unwrap_err();
    assert_eq!(err, LogError::Sealed);

    let err = zombie.close(&mut ms, &mut cs).unwrap_err();
    assert!(matches!(err, LogError::StaleEpoch { .. }));

    let reader = LogReader::open("fenced", 1024, &ms).unwrap();
    let recs = reader.read_from(0, 10, &cs).unwrap();
    let payloads: Vec<&[u8]> = recs.iter().map(|r| r.payload.as_slice()).collect();
    assert_eq!(payloads, vec![b"r0".as_slice(), b"r1".as_slice()]);
}

#[test]
fn degraded_write_triggers_rollover_and_repair_hint() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(64 * 1024, 4096);

    let mut writer =
        LogWriter::open("degraded", 1, cfg, 5_000, 0, &mut ms, &mut cs).expect("open writer");
    let first_chunk = writer.manifest().segments[0].chunk_id;
    cs.degraded_appends.push_back(true);

    let lsn = writer.append(b"degraded-rec", &mut ms, &mut cs).unwrap();
    assert_eq!(lsn, 0);
    assert_eq!(writer.manifest().segments.len(), 2);
    assert!(writer.manifest().segments[0].sealed);
    assert!(!writer.manifest().segments[1].sealed);

    let hints = writer.drain_repair_hints();
    assert_eq!(hints.len(), 1);
    assert_eq!(hints[0].chunk_id, first_chunk);
}

#[test]
fn recovery_truncates_torn_and_corrupt_tail_bytes() {
    {
        let mut ms = SimManifestStore::default();
        let mut cs = SimChunkStore::default();
        let cfg = test_cfg(64 * 1024, 4096);

        let mut writer =
            LogWriter::open("torn", 1, cfg.clone(), 1_000, 0, &mut ms, &mut cs).unwrap();
        let chunk_id = writer.manifest().segments[0].chunk_id;
        assert_eq!(writer.append(b"good-0", &mut ms, &mut cs).unwrap(), 0);
        assert_eq!(writer.append(b"good-1", &mut ms, &mut cs).unwrap(), 1);
        cs.inject_raw_tail(7, chunk_id, b"MZLG\x10\x00");
        drop(writer);

        let mut recovered =
            LogWriter::open("torn", 2, cfg, 1_000, 2_000, &mut ms, &mut cs).unwrap();
        assert_eq!(recovered.next_lsn(), 2);
        assert_eq!(
            recovered
                .append(b"after-recovery", &mut ms, &mut cs)
                .unwrap(),
            2
        );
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

    {
        let mut ms = SimManifestStore::default();
        let mut cs = SimChunkStore::default();
        let cfg = test_cfg(64 * 1024, 4096);

        let mut writer =
            LogWriter::open("corrupt", 1, cfg.clone(), 1_000, 0, &mut ms, &mut cs).unwrap();
        let chunk_id = writer.manifest().segments[0].chunk_id;
        assert_eq!(writer.append(b"first", &mut ms, &mut cs).unwrap(), 0);
        let after_first = writer.manifest().segments[0].byte_len as usize;
        assert_eq!(writer.append(b"second", &mut ms, &mut cs).unwrap(), 1);
        cs.flip_byte(7, chunk_id, after_first + 30);
        drop(writer);

        let mut recovered =
            LogWriter::open("corrupt", 2, cfg, 1_000, 2_000, &mut ms, &mut cs).unwrap();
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
    let cfg = test_cfg(64, 4096);

    let mut writer = LogWriter::open("trim-safe", 1, cfg, 5_000, 0, &mut ms, &mut cs).unwrap();
    let seg0_chunk = writer.manifest().segments[0].chunk_id;
    let payload = [0x42u8; 80];
    assert_eq!(writer.append(&payload, &mut ms, &mut cs).unwrap(), 0);
    assert_eq!(writer.append(&payload, &mut ms, &mut cs).unwrap(), 1);
    assert!(writer.manifest().segments[0].sealed);

    ms.fail_next_cas = Some(LogError::StaleEpoch {
        expected: 99,
        actual: writer.epoch(),
    });
    let err = writer.trim_before(1, &mut ms, &mut cs).unwrap_err();
    assert!(matches!(err, LogError::StaleEpoch { .. }));
    assert!(
        cs.deleted.is_empty(),
        "must not delete chunks when CAS fails"
    );
    assert!(cs.has_chunk(7, seg0_chunk));
    assert_eq!(writer.manifest().trimmed_lsn, 0);

    let dropped = writer.trim_before(1, &mut ms, &mut cs).unwrap();
    assert_eq!(dropped, 1);
    assert_eq!(cs.deleted, vec![(7, seg0_chunk)]);
    assert!(!cs.has_chunk(7, seg0_chunk));
}

#[test]
fn commit_prepared_append_validates_state_and_poisons_on_mismatch() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(64 * 1024, 4096);

    let mut writer = LogWriter::open("prep", 1, cfg, 5_000, 0, &mut ms, &mut cs).unwrap();
    let p0 = writer.try_prepare_append(b"alpha").expect("prepare alpha");
    let expected_len = p0.frame.len() as u64;
    writer.commit_prepared_append(&p0, expected_len).unwrap();
    assert_eq!(writer.next_lsn(), 1);

    // Mismatched acknowledged length poisons writer.
    let p1 = writer.try_prepare_append(b"beta").expect("prepare beta");
    let err = writer
        .commit_prepared_append(&p1, expected_len + p1.frame.len() as u64 + 1)
        .unwrap_err();
    assert!(matches!(err, LogError::OffsetMismatch { .. }));
    assert!(writer.is_poisoned());
    assert!(writer.try_prepare_append(b"gamma").is_none());
    assert!(writer.commit_prepared_append(&p1, expected_len + p1.frame.len() as u64).is_err());

    // Wrong segment / stale offset / wrong LSN also reject.
    let mut w2 = LogWriter::open("prep2", 1, test_cfg(64 * 1024, 4096), 5_000, 0, &mut ms, &mut cs)
        .unwrap();
    let mut bad = w2.try_prepare_append(b"x").unwrap();
    bad.lsn = 99;
    let len = bad.frame.len() as u64;
    assert!(w2.commit_prepared_append(&bad, len).is_err());
    assert!(w2.is_poisoned());
}

#[test]
fn roll_segment_cas_failure_marks_sealed_poisons_and_reuses_seal_on_retry() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(64 * 1024, 4096);

    let mut writer = LogWriter::open("roll-fail", 1, cfg, 5_000, 0, &mut ms, &mut cs).unwrap();
    writer.append(b"rec-0", &mut ms, &mut cs).unwrap();

    ms.fail_next_cas = Some(LogError::Io("transient cas failure".to_owned()));
    let err = writer.seal_and_roll(&mut ms, &mut cs).unwrap_err();
    assert!(matches!(err, LogError::Io(_)));
    assert!(writer.is_poisoned());
    assert!(writer.manifest().segments[0].sealed);
    assert!(writer.try_prepare_append(b"blocked").is_none());
    assert!(writer.append(b"blocked", &mut ms, &mut cs).is_err());
    let seals_after_fail = cs.seal_calls;

    // Retry reuses already-recorded seal length without re-calling seal_chunk.
    writer.seal_and_roll(&mut ms, &mut cs).unwrap();
    assert_eq!(cs.seal_calls, seals_after_fail);
    assert!(!writer.is_poisoned());
    assert_eq!(writer.manifest().segments.len(), 2);
    assert_eq!(writer.append(b"rec-1", &mut ms, &mut cs).unwrap(), 1);
}

#[test]
fn reconcile_segment_rejects_oversized_sealed_len() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(64 * 1024, 4096);

    let mut writer = LogWriter::open("huge-len", 1, cfg.clone(), 1_000, 0, &mut ms, &mut cs)
        .unwrap();
    let chunk_id = writer.manifest().segments[0].chunk_id;
    writer.append(b"seed", &mut ms, &mut cs).unwrap();
    cs.chunks.get_mut(&(7, chunk_id)).unwrap().override_sealed_len =
        Some(MAX_RECONCILE_SEGMENT_BYTES + 1);
    drop(writer);

    let err = match LogWriter::open("huge-len", 2, cfg, 1_000, 2_000, &mut ms, &mut cs) {
        Ok(_) => panic!("expected Corrupt for oversized segment length"),
        Err(e) => e,
    };
    assert!(matches!(err, LogError::Corrupt(_)));
}

#[test]
fn append_batch_prerolls_before_exceeding_max_segment_bytes() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(100, 4096);

    let mut writer = LogWriter::open("preroll", 1, cfg, 5_000, 0, &mut ms, &mut cs).unwrap();
    // 28B header + 32B payload = 60B (fits within 100B).
    writer.append(&[1u8; 32], &mut ms, &mut cs).unwrap();
    assert_eq!(writer.manifest().segments.len(), 1);
    assert_eq!(writer.manifest().segments[0].byte_len, 60);

    // Next 60B record would push seg 0 to 120B > 100B; must pre-roll first.
    writer.append(&[2u8; 32], &mut ms, &mut cs).unwrap();
    assert_eq!(writer.manifest().segments.len(), 2);
    assert!(writer.manifest().segments[0].sealed);
    assert_eq!(writer.manifest().segments[0].byte_len, 60);
    assert_eq!(writer.manifest().segments[1].byte_len, 60);
}

#[test]
fn tail_reader_sees_appends_after_mid_segment_trim_manifest_commit() {
    let mut ms = SimManifestStore::default();
    let mut cs = SimChunkStore::default();
    let cfg = test_cfg(256, 4096);

    let mut writer = LogWriter::open("tail-trim", 1, cfg, 5_000, 0, &mut ms, &mut cs).unwrap();
    // Fill seg 0 and force rollover to seg 1.
    assert_eq!(writer.append(&[0xAAu8; 100], &mut ms, &mut cs).unwrap(), 0);
    assert_eq!(writer.append(&[0xBBu8; 100], &mut ms, &mut cs).unwrap(), 1);
    writer.seal_and_roll(&mut ms, &mut cs).unwrap();
    assert_eq!(writer.manifest().segments.len(), 2);
    assert!(writer.manifest().segments[0].sealed);

    // Append LSN 2 to unsealed seg 1, then trim seg 0 so the persisted manifest
    // records seg 1 with `sealed: false, end_lsn: Some(2)`.
    assert_eq!(writer.append(b"seg1-first", &mut ms, &mut cs).unwrap(), 2);
    assert_eq!(writer.trim_before(2, &mut ms, &mut cs).unwrap(), 1);

    // Steady-state appends to unsealed seg 1 do not commit the manifest.
    let cas_before = ms.cas_calls;
    assert_eq!(writer.append(b"seg1-tail-3", &mut ms, &mut cs).unwrap(), 3);
    assert_eq!(writer.append(b"seg1-tail-4", &mut ms, &mut cs).unwrap(), 4);
    assert_eq!(ms.cas_calls, cas_before);

    let reader = LogReader::open("tail-trim", 4096, &ms).unwrap();
    let cached_seg = &reader.manifest().unwrap().segments[0];
    assert!(!cached_seg.sealed);
    assert_eq!(cached_seg.end_lsn, Some(2));

    let recs = reader.read_from(3, 10, &cs).unwrap();
    let got: Vec<(u64, &[u8])> = recs.iter().map(|r| (r.lsn, r.payload.as_slice())).collect();
    assert_eq!(
        got,
        vec![(3, b"seg1-tail-3".as_slice()), (4, b"seg1-tail-4".as_slice())]
    );
}
