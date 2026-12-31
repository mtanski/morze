use std::sync::{Arc, Mutex};

use morze_lsm::LsmConfig;
use turso_core::types::{IOResult, ImmutableRecord, SeekKey, SeekOp, SeekResult};
use turso_core::{BTreeKey, CursorTrait, RowStorageEngine, Value, ValueRef};

use crate::async_io::{AsyncSstIo, PendingSstRead, SstReadHandle, SstReadKind};
use crate::cursor::MorzeCursor;
use crate::engine::{KeyLayout, LaneDbHandle, MorzeRowEngine, MutexState, TableBinding};
use crate::memcmp::KeySpec;
use crate::store::{InMemoryChunkStore, InMemoryWalSink, SstChunkStore};

#[test]
fn index_cursor_uses_index_info_specs_including_desc_nocase_and_rtrim() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    // SAFETY: Strictly single-threaded unit test.
    let handle = unsafe { LaneDbHandle::open(LsmConfig::default(), store, wal) }.unwrap();
    handle
        .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
        .unwrap();
    handle
        .execute("CREATE INDEX idx_name_asc ON t (name COLLATE NOCASE ASC)")
        .unwrap();
    handle
        .execute("CREATE INDEX idx_name_desc ON t (name DESC)")
        .unwrap();
    handle
        .execute("CREATE INDEX idx_name_rtrim ON t (name COLLATE RTRIM ASC)")
        .unwrap();

    let idx_roots = handle
        .query_rows("SELECT rootpage FROM sqlite_schema WHERE type = 'index'")
        .unwrap();
    assert_eq!(idx_roots.len(), 3);
    for row in idx_roots {
        let root = row[0].as_int().unwrap();
        let mut binding = TableBinding::default_for_root_page(root, true, true).unwrap();
        binding.table_id = 0x8000 | (root as u16 & 0x7FFF);
        // Poison binding.key_specs with DESC to prove cursor uses IndexInfo.
        binding.key_specs = vec![KeySpec::desc()];
        handle.engine.register_binding(root, binding);
    }

    handle
        .execute(
            "INSERT INTO t (id, name) VALUES (1, 'charlie'), (2, 'Alpha'), (3, 'bravo'), (4, 'alpha   ')",
        )
        .unwrap();

    let asc_rows = handle
        .query_rows(
            "SELECT name FROM t INDEXED BY idx_name_asc WHERE name COLLATE NOCASE >= 'b' ORDER BY name COLLATE NOCASE ASC",
        )
        .unwrap();
    let asc_names: Vec<&str> = asc_rows.iter().map(|r| r[0].to_text().unwrap()).collect();
    assert_eq!(asc_names, vec!["bravo", "charlie"]);

    let desc_rows = handle
        .query_rows("SELECT name FROM t INDEXED BY idx_name_desc ORDER BY name DESC")
        .unwrap();
    let desc_names: Vec<&str> = desc_rows.iter().map(|r| r[0].to_text().unwrap()).collect();
    assert_eq!(desc_names, vec!["charlie", "bravo", "alpha   ", "Alpha"]);

    let rtrim_rows = handle
        .query_rows(
            "SELECT id FROM t INDEXED BY idx_name_rtrim WHERE name = 'alpha' COLLATE RTRIM",
        )
        .unwrap();
    assert_eq!(rtrim_rows.len(), 1);
    assert_eq!(rtrim_rows[0][0].as_int(), Some(4));
}

#[derive(Default)]
struct DeferredAsyncIo {
    submitted: Mutex<Vec<(SstReadKind, u64, u128, u64, u32, SstReadHandle)>>,
}

impl AsyncSstIo for DeferredAsyncIo {
    fn submit_read(
        &self,
        kind: SstReadKind,
        sst_id: u64,
        chunk_id: u128,
        offset: u64,
        len: u32,
    ) -> PendingSstRead {
        let (pending, handle) = PendingSstRead::new(kind, sst_id, chunk_id, offset, len);
        self.submitted
            .lock()
            .unwrap()
            .push((kind, sst_id, chunk_id, offset, len, handle));
        pending
    }
}

#[test]
fn cursor_yields_io_result_io_on_cache_miss_and_resumes_cleanly() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let async_io = Arc::new(DeferredAsyncIo::default());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store.clone(), wal)
        .with_async_io(async_io.clone());
    let binding = TableBinding::default_for_root_page(2, false, true).unwrap();
    engine.register_binding(2, binding);

    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(777)], 1).unwrap();
    assert!(matches!(
        cur.insert(&BTreeKey::TableRowId((42, Some(&rec)))).unwrap(),
        IOResult::Done(())
    ));
    engine.commit().unwrap();
    {
        let mut guard = engine.state.lock().unwrap();
        guard.lsm.freeze_memtable();
        let (meta, bytes) = guard.lsm.build_l0_sst(99).expect("build sst");
        store.put_chunk(meta.chunk_id.into(), bytes).unwrap();
        guard.lsm.commit_flush(meta, 1);
        guard.bump_epoch();
    }

    let step1 = cur
        .seek(SeekKey::TableRowId(42), SeekOp::GE { eq_only: true })
        .unwrap();
    assert!(step1.is_io(), "expected IOResult::IO for NeedMeta");

    let step1_again = cur
        .seek(SeekKey::TableRowId(42), SeekOp::GE { eq_only: true })
        .unwrap();
    assert!(step1_again.is_io(), "expected IOResult::IO while pending");
    assert_eq!(async_io.submitted.lock().unwrap().len(), 1);

    let (kind, _sst_id, chunk_id, off, len, handle) =
        async_io.submitted.lock().unwrap().remove(0);
    assert_eq!(kind, SstReadKind::Meta);
    handle.complete_ok(store.get_range(chunk_id, off, len).unwrap());

    let step2 = cur
        .seek(SeekKey::TableRowId(42), SeekOp::GE { eq_only: true })
        .unwrap();
    assert!(step2.is_io(), "expected IOResult::IO for NeedBlock");

    let (kind, _sst_id, chunk_id, off, len, handle) =
        async_io.submitted.lock().unwrap().remove(0);
    assert_eq!(kind, SstReadKind::Block);
    handle.complete_ok(store.get_range(chunk_id, off, len).unwrap());

    let step3 = cur
        .seek(SeekKey::TableRowId(42), SeekOp::GE { eq_only: true })
        .unwrap();
    assert!(matches!(step3, IOResult::Done(SeekResult::Found)));
    assert!(matches!(cur.rowid().unwrap(), IOResult::Done(Some(42))));
    let rec_out = match cur.record().unwrap() {
        IOResult::Done(Some(r)) => r,
        other => panic!("expected Done(Some(rec)), got {other:?}"),
    };
    assert_eq!(
        rec_out.get_values().unwrap()[0],
        ValueRef::Numeric(turso_core::Numeric::Integer(777))
    );
}

#[test]
fn cursor_propagates_async_io_error() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let async_io = Arc::new(DeferredAsyncIo::default());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store.clone(), wal)
        .with_async_io(async_io.clone());
    let binding = TableBinding::default_for_root_page(2, false, true).unwrap();
    engine.register_binding(2, binding);

    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(1)], 1).unwrap();
    assert!(matches!(
        cur.insert(&BTreeKey::TableRowId((1, Some(&rec)))).unwrap(),
        IOResult::Done(())
    ));
    engine.commit().unwrap();
    {
        let mut guard = engine.state.lock().unwrap();
        guard.lsm.freeze_memtable();
        let (meta, bytes) = guard.lsm.build_l0_sst(123).expect("build sst");
        store.put_chunk(meta.chunk_id.into(), bytes).unwrap();
        guard.lsm.commit_flush(meta, 1);
        guard.bump_epoch();
    }

    assert!(cur
        .seek(SeekKey::TableRowId(1), SeekOp::GE { eq_only: true })
        .unwrap()
        .is_io());
    let (_, _, _, _, _, handle) = async_io.submitted.lock().unwrap().remove(0);
    handle.complete_err("simulated fiber fs error".to_string());

    let err = cur
        .seek(SeekKey::TableRowId(1), SeekOp::GE { eq_only: true })
        .unwrap_err();
    assert!(
        err.to_string().contains("simulated fiber fs error"),
        "unexpected error: {err}"
    );
}

fn flush_engine_l0(engine: &MorzeRowEngine, store: &InMemoryChunkStore, sst_id: u64) {
    let mut guard = engine.state.lock().unwrap();
    guard.lsm.freeze_memtable();
    let (meta, bytes) = guard.lsm.build_l0_sst(sst_id).expect("build sst");
    store.put_chunk(meta.chunk_id.into(), bytes).unwrap();
    guard.lsm.commit_flush(meta, 1);
    guard.bump_epoch();
}

fn drain_async_io(
    async_io: &DeferredAsyncIo,
    store: &InMemoryChunkStore,
) -> usize {
    let mut drained = 0usize;
    loop {
        let next = async_io.submitted.lock().unwrap().pop();
        let Some((_kind, _sst_id, chunk_id, off, len, handle)) = next else {
            break;
        };
        handle.complete_ok(store.get_range(chunk_id, off, len).unwrap());
        drained += 1;
    }
    drained
}

#[test]
fn cursor_last_yields_io_and_returns_highest_entry() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let async_io = Arc::new(DeferredAsyncIo::default());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store.clone(), wal)
        .with_async_io(async_io.clone());
    engine.register_binding(2, TableBinding::default_for_root_page(2, false, true).unwrap());

    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    for id in [10i64, 20, 30] {
        let rec = ImmutableRecord::from_values(&[Value::from_i64(id * 10)], 1).unwrap();
        assert!(matches!(
            cur.insert(&BTreeKey::TableRowId((id, Some(&rec)))).unwrap(),
            IOResult::Done(())
        ));
    }
    engine.commit().unwrap();
    flush_engine_l0(&engine, &store, 201);

    let mut io_yields = 0usize;
    loop {
        match cur.last().unwrap() {
            IOResult::IO(_) => {
                io_yields += 1;
                assert!(drain_async_io(&async_io, &store) > 0);
            }
            IOResult::Done(()) => break,
        }
    }
    assert!(io_yields >= 2, "expected Meta + Block IOResult::IO yields");
    assert!(matches!(cur.rowid().unwrap(), IOResult::Done(Some(30))));
}

#[test]
fn cursor_count_yields_io_and_counts_overlay_and_lsm() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let async_io = Arc::new(DeferredAsyncIo::default());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store.clone(), wal)
        .with_async_io(async_io.clone());
    engine.register_binding(2, TableBinding::default_for_root_page(2, false, true).unwrap());

    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    for id in [1i64, 3, 2] {
        let rec = ImmutableRecord::from_values(&[Value::from_i64(id)], 1).unwrap();
        assert!(matches!(
            cur.insert(&BTreeKey::TableRowId((id, Some(&rec)))).unwrap(),
            IOResult::Done(())
        ));
    }
    engine.commit().unwrap();
    flush_engine_l0(&engine, &store, 202);

    // Mask SST row 2 via overlay delete, and add uncommitted overlay row 4.
    assert!(matches!(cur.delete().unwrap(), IOResult::Done(())));
    let mut cur2 = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec4 = ImmutableRecord::from_values(&[Value::from_i64(4)], 1).unwrap();
    assert!(matches!(
        cur2.insert(&BTreeKey::TableRowId((4, Some(&rec4)))).unwrap(),
        IOResult::Done(())
    ));

    let mut io_yields = 0usize;
    let total = loop {
        match cur.count().unwrap() {
            IOResult::IO(_) => {
                io_yields += 1;
                assert!(drain_async_io(&async_io, &store) > 0);
            }
            IOResult::Done(n) => break n,
        }
    };
    assert!(io_yields >= 2, "expected Meta + Block IOResult::IO yields");
    assert_eq!(total, 3);
}

#[test]
fn cursor_async_le_all_ff_index_key_yields_io_and_finds_last() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let async_io = Arc::new(DeferredAsyncIo::default());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store.clone(), wal)
        .with_async_io(async_io.clone());
    let mut binding = TableBinding::default_for_root_page(3, true, true).unwrap();
    binding.table_id = 0xFFFF;
    engine.register_binding(3, binding.clone());

    let rec_lo = ImmutableRecord::from_values(&[Value::from_i64(11)], 1).unwrap();
    let rec_hi = ImmutableRecord::from_values(&[Value::from_i64(22)], 1).unwrap();
    {
        let mut guard = engine.state.lock().unwrap();
        guard
            .lsm
            .put_cf(0, vec![0xFF, 0xFF, 0xFE], rec_lo.get_payload().to_vec(), 1);
        guard
            .lsm
            .put_cf(0, vec![0xFF, 0xFF, 0xFF], rec_hi.get_payload().to_vec(), 1);
    }
    flush_engine_l0(&engine, &store, 203);

    let mut cur = MorzeCursor::new(
        MutexState(Arc::clone(&engine.state)),
        store.clone(),
        Some(async_io.clone()),
        3,
        binding,
    );
    let mut io_yields = 0usize;
    let res = loop {
        match cur
            .seek_with_encoded_key(&[0xFF, 0xFF, 0xFF], SeekOp::LE { eq_only: false })
            .unwrap()
        {
            IOResult::IO(_) => {
                io_yields += 1;
                assert!(drain_async_io(&async_io, &store) > 0);
            }
            IOResult::Done(sr) => break sr,
        }
    };
    assert!(io_yields >= 2, "expected Meta + Block IOResult::IO yields");
    assert!(matches!(res, SeekResult::Found));
    assert!(matches!(cur.rowid().unwrap(), IOResult::Done(Some(22))));
}

#[test]
fn cursor_transient_async_io_error_does_not_poison_retry() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let async_io = Arc::new(DeferredAsyncIo::default());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store.clone(), wal)
        .with_async_io(async_io.clone());
    engine.register_binding(2, TableBinding::default_for_root_page(2, false, true).unwrap());

    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec = ImmutableRecord::from_values(&[Value::from_i64(55)], 1).unwrap();
    assert!(matches!(
        cur.insert(&BTreeKey::TableRowId((5, Some(&rec)))).unwrap(),
        IOResult::Done(())
    ));
    engine.commit().unwrap();
    flush_engine_l0(&engine, &store, 204);

    assert!(cur
        .seek(SeekKey::TableRowId(5), SeekOp::GE { eq_only: true })
        .unwrap()
        .is_io());
    let (_, _, _, _, _, handle) = async_io.submitted.lock().unwrap().remove(0);
    handle.complete_err("transient network blip".to_string());

    let err = cur
        .seek(SeekKey::TableRowId(5), SeekOp::GE { eq_only: true })
        .unwrap_err();
    assert!(err.to_string().contains("transient network blip"));

    // Retry the exact same seek; seen_metas/seen_blocks must have been cleared.
    let mut io_yields = 0usize;
    let res = loop {
        match cur
            .seek(SeekKey::TableRowId(5), SeekOp::GE { eq_only: true })
            .unwrap()
        {
            IOResult::IO(_) => {
                io_yields += 1;
                assert!(drain_async_io(&async_io, &store) > 0);
            }
            IOResult::Done(sr) => break sr,
        }
    };
    assert!(io_yields >= 2);
    assert!(matches!(res, SeekResult::Found));
    assert!(matches!(cur.rowid().unwrap(), IOResult::Done(Some(5))));
}

#[test]
fn dropped_sst_read_handle_surfaces_error_instead_of_stalling() {
    let (pending, handle) = PendingSstRead::new(SstReadKind::Meta, 7, 1, 0, 64);
    assert!(!pending.is_finished());
    drop(handle);
    assert!(pending.is_finished());
    let err = pending.take_result().unwrap_err();
    assert!(
        err.contains("dropped before completion"),
        "unexpected error: {err}"
    );
}

fn run_async_skip_assertions(
    max_cached_blocks: usize,
    split_ssts: bool,
    flush_order: &[i64],
    check_backward: bool,
    check_forward: bool,
    base_sst_id: u64,
) {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let async_io = Arc::new(DeferredAsyncIo::default());
    let cfg = LsmConfig {
        block_size: 64,
        max_cached_blocks,
        ..LsmConfig::default()
    };
    let engine = MorzeRowEngine::new(cfg, store.clone(), wal).with_async_io(async_io.clone());
    engine.register_binding(2, TableBinding::default_for_root_page(2, false, true).unwrap());

    let mut cur = engine.open_cursor(2, false, true, 1, true).unwrap();
    // Large payloads place rowids 1, 2, 3 in separate 64B blocks (or separate L0 SSTs).
    let pad = vec![b'x'; 80];
    for &id in flush_order {
        let rec = ImmutableRecord::from_values(
            &[Value::from_i64(id * 10), Value::Blob(pad.clone())],
            2,
        )
        .unwrap();
        assert!(matches!(
            cur.insert(&BTreeKey::TableRowId((id, Some(&rec)))).unwrap(),
            IOResult::Done(())
        ));
        if split_ssts {
            engine.commit().unwrap();
            flush_engine_l0(&engine, &store, base_sst_id + id as u64);
        }
    }
    if !split_ssts {
        engine.commit().unwrap();
        flush_engine_l0(&engine, &store, base_sst_id);
    }

    // Shadow keys 1 and 3 in the overlay so only rowid 2 is live (cache stays cold).
    let (k1, k3) = {
        let g = engine.state.lock().unwrap();
        let mut k1 = g.bindings[&2].full_prefix();
        crate::memcmp::encode_col_into(&mut k1, &crate::memcmp::KeyCol::Int(1), KeySpec::asc());
        let mut k3 = g.bindings[&2].full_prefix();
        crate::memcmp::encode_col_into(&mut k3, &crate::memcmp::KeyCol::Int(3), KeySpec::asc());
        (k1, k3)
    };
    {
        let mut g = engine.state.lock().unwrap();
        g.overlay.try_delete(0, k1).unwrap();
        g.overlay.try_delete(0, k3).unwrap();
        g.bump_epoch();
    }
    let mut cur_del = engine.open_cursor(2, false, true, 1, true).unwrap();

    if check_backward {
        // 1. last() must skip shadowed rowid 3 and land on live rowid 2.
        let mut steps = 0usize;
        loop {
            steps += 1;
            assert!(steps < 32, "async last() livelocked");
            match cur.last().unwrap() {
                IOResult::IO(_) => assert!(drain_async_io(&async_io, &store) > 0),
                IOResult::Done(()) => break,
            }
        }
        assert!(matches!(cur.rowid().unwrap(), IOResult::Done(Some(2))));

        // 2. SeekOp::LE from rowid 3 must skip shadowed rowid 3 and land on live rowid 2.
        let mut steps = 0usize;
        let res = loop {
            steps += 1;
            assert!(steps < 32, "async LE livelocked");
            match cur_del
                .seek(SeekKey::TableRowId(3), SeekOp::LE { eq_only: false })
                .unwrap()
            {
                IOResult::IO(_) => assert!(drain_async_io(&async_io, &store) > 0),
                IOResult::Done(sr) => break sr,
            }
        };
        assert!(matches!(res, SeekResult::Found));
        assert!(matches!(cur_del.rowid().unwrap(), IOResult::Done(Some(2))));
    }

    if check_forward {
        // 3. SeekOp::GE from rowid 1 must skip shadowed rowid 1 and land on live rowid 2.
        let mut steps = 0usize;
        let res = loop {
            steps += 1;
            assert!(steps < 32, "async GE livelocked");
            match cur_del
                .seek(SeekKey::TableRowId(1), SeekOp::GE { eq_only: false })
                .unwrap()
            {
                IOResult::IO(_) => assert!(drain_async_io(&async_io, &store) > 0),
                IOResult::Done(sr) => break sr,
            }
        };
        assert!(matches!(res, SeekResult::Found));
        assert!(matches!(cur_del.rowid().unwrap(), IOResult::Done(Some(2))));
    }
}

#[test]
fn async_skip_persists_across_pending_with_one_block_cache() {
    run_async_skip_assertions(1, true, &[1, 2, 3], true, false, 205);
    run_async_skip_assertions(1, true, &[3, 2, 1], false, true, 210);
}

#[test]
fn async_skip_persists_across_pending_single_sst_two_block_cache() {
    run_async_skip_assertions(2, false, &[1, 2, 3], true, true, 220);
}

#[test]
fn cursor_async_prefetch_batches_rows_and_invalidates_on_mutation() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let async_io = Arc::new(DeferredAsyncIo::default());
    let cfg = LsmConfig {
        block_size: 4096,
        max_cached_blocks: 64,
        ..LsmConfig::default()
    };
    let engine = MorzeRowEngine::new(cfg, store.clone(), wal).with_async_io(async_io.clone());
    let binding = TableBinding::default_for_root_page(2, false, true).unwrap();
    engine.register_binding(2, binding.clone());

    let mut writer = engine.open_cursor(2, false, true, 1, true).unwrap();
    for id in 1i64..=100 {
        let rec = ImmutableRecord::from_values(&[Value::from_i64(id * 10)], 1).unwrap();
        assert!(matches!(
            writer.insert(&BTreeKey::TableRowId((id, Some(&rec)))).unwrap(),
            IOResult::Done(())
        ));
    }
    engine.commit().unwrap();
    flush_engine_l0(&engine, &store, 300);

    let mut cur = MorzeCursor::new(
        MutexState(Arc::clone(&engine.state)),
        store.clone(),
        Some(async_io.clone()),
        2,
        binding.clone(),
    );
    // Rewind fills prefetch batch (up to 64 rows) in a single async Meta+Block load.
    let mut rewind_ios = 0usize;
    loop {
        match cur.rewind().unwrap() {
            IOResult::IO(_) => {
                rewind_ios += 1;
                assert!(drain_async_io(&async_io, &store) > 0);
            }
            IOResult::Done(()) => break,
        }
    }
    assert!(rewind_ios >= 2);
    assert!(matches!(cur.rowid().unwrap(), IOResult::Done(Some(1))));
    assert_eq!(cur.prefetch.len(), 63, "rewind must fill prefetch up to PREFETCH_BATCH=64");

    // First 63 next() calls must be served directly from prefetch with zero IO yields.
    let mut seen = vec![1i64];
    for _ in 0..63 {
        assert!(matches!(cur.next().unwrap(), IOResult::Done(())));
        match cur.rowid().unwrap() {
            IOResult::Done(Some(id)) => seen.push(id),
            other => panic!("expected prefetched row, got {other:?}"),
        }
    }
    assert_eq!(seen.len(), 64);

    // Mutate row 65 in overlay; mutation_epoch must invalidate any subsequent prefetch.
    let mut mutator = engine.open_cursor(2, false, true, 1, true).unwrap();
    let rec65 = ImmutableRecord::from_values(&[Value::from_i64(6500)], 1).unwrap();
    assert!(matches!(
        mutator.insert(&BTreeKey::TableRowId((65, Some(&rec65)))).unwrap(),
        IOResult::Done(())
    ));
    let mut next_ios = 0usize;
    while matches!(cur.rowid().unwrap(), IOResult::Done(Some(_))) {
        match cur.next().unwrap() {
            IOResult::IO(_) => {
                next_ios += 1;
                assert!(drain_async_io(&async_io, &store) > 0);
            }
            IOResult::Done(()) => {
                if let IOResult::Done(Some(id)) = cur.rowid().unwrap() {
                    if id == 65 {
                        let rec = match cur.record().unwrap() {
                            IOResult::Done(Some(r)) => r,
                            other => panic!("expected record for row 65, got {other:?}"),
                        };
                        assert_eq!(
                            rec.get_values().unwrap()[0],
                            ValueRef::Numeric(turso_core::Numeric::Integer(6500))
                        );
                    }
                    seen.push(id);
                }
            }
        }
    }
    let expected: Vec<i64> = (1..=100).collect();
    assert_eq!(seen, expected);
    assert_eq!(next_ios, 0, "remaining rows live in cached block and prefetch");

    // Verify backward async prefetch fills self.prefetch on prev() and handles mutation invalidation.
    let mut bcur = MorzeCursor::new(
        MutexState(Arc::clone(&engine.state)),
        store.clone(),
        Some(async_io.clone()),
        2,
        binding,
    );
    loop {
        match bcur.last().unwrap() {
            IOResult::IO(_) => assert!(drain_async_io(&async_io, &store) > 0),
            IOResult::Done(()) => break,
        }
    }
    assert!(matches!(bcur.rowid().unwrap(), IOResult::Done(Some(100))));
    assert!(matches!(bcur.prev().unwrap(), IOResult::Done(())));
    assert!(matches!(bcur.rowid().unwrap(), IOResult::Done(Some(99))));
    assert_eq!(bcur.prefetch.len(), 63, "async prev() must fill prefetch up to PREFETCH_BATCH=64");

    // Insert mutation invalidating backward prefetch cache; subsequent prev() must still yield exact key order.
    let rec98 = ImmutableRecord::from_values(&[Value::from_i64(9800)], 1).unwrap();
    assert!(matches!(
        mutator.insert(&BTreeKey::TableRowId((98, Some(&rec98)))).unwrap(),
        IOResult::Done(())
    ));
    let mut bseen = vec![100i64, 99];
    while matches!(bcur.rowid().unwrap(), IOResult::Done(Some(_))) {
        match bcur.prev().unwrap() {
            IOResult::IO(_) => assert!(drain_async_io(&async_io, &store) > 0),
            IOResult::Done(()) => {
                if let IOResult::Done(Some(id)) = bcur.rowid().unwrap() {
                    if id == 98 {
                        let rec = match bcur.record().unwrap() {
                            IOResult::Done(Some(r)) => r,
                            other => panic!("expected record for row 98, got {other:?}"),
                        };
                        assert_eq!(
                            rec.get_values().unwrap()[0],
                            ValueRef::Numeric(turso_core::Numeric::Integer(9800))
                        );
                    }
                    bseen.push(id);
                }
            }
        }
    }
    let bexpected: Vec<i64> = (1..=100).rev().collect();
    assert_eq!(bseen, bexpected);
}

#[test]
fn shard_key_range_rejects_out_of_range_writes_and_allows_sys_meta() {
    let engine = unsafe { crate::LaneRowEngine::in_memory() };
    engine.set_auto_register_bindings(false);

    // User dedicated non-inlined CF (`cf_id = 1`, `table_id = 0`) stores
    // `[0x00, 0x00] || encoded_key`.
    engine.register_binding(
        2,
        TableBinding {
            cf_id: 1,
            key_prefix: Vec::new(),
            table_id: 0,
            is_index: false,
            has_rowid: true,
            key_specs: Vec::new(),
            col_types: Vec::new(),
            key_layout: KeyLayout::Prefixed,
        },
    );
    // System metadata CF (`cf_id = 0`) is exempt from range checks.
    engine.register_binding(
        3,
        TableBinding {
            cf_id: 0,
            key_prefix: Vec::new(),
            table_id: u16::MAX,
            is_index: false,
            has_rowid: true,
            key_specs: Vec::new(),
            col_types: Vec::new(),
            key_layout: KeyLayout::Prefixed,
        },
    );

    let binding_2 = TableBinding {
        cf_id: 1,
        key_prefix: Vec::new(),
        table_id: 0,
        is_index: false,
        has_rowid: true,
        key_specs: Vec::new(),
        col_types: Vec::new(),
        key_layout: KeyLayout::Prefixed,
    };
    let mut cur_for_bounds = MorzeCursor::new(
        engine.state.clone(),
        engine.store.clone(),
        None,
        2,
        binding_2,
    );
    cur_for_bounds.encode_rowid_key_into(10);
    let low_key = cur_for_bounds.key_buf[2..].to_vec();
    cur_for_bounds.encode_rowid_key_into(20);
    let high_key = cur_for_bounds.key_buf[2..].to_vec();
    drop(cur_for_bounds);

    engine.set_shard_key_range(low_key, high_key);

    let rec = ImmutableRecord::from_values(&[Value::from_i64(42)], 1).unwrap();
    let mut user_cur = engine.open_cursor(2, false, true, 1, true).unwrap();

    // Below low_key (9 < 10) -> rejected.
    let err = user_cur
        .insert(&BTreeKey::TableRowId((9, Some(&rec))))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("key out of shard range [low_key, high_key)"),
        "unexpected error: {err}"
    );

    // At high_key (20 >= 20) -> rejected (half-open interval).
    let err = user_cur
        .insert(&BTreeKey::TableRowId((20, Some(&rec))))
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("key out of shard range [low_key, high_key)"),
        "unexpected error: {err}"
    );

    // In-range [10, 20): 10 and 19 succeed.
    assert!(matches!(
        user_cur
            .insert(&BTreeKey::TableRowId((10, Some(&rec))))
            .unwrap(),
        IOResult::Done(())
    ));
    assert!(matches!(
        user_cur
            .insert(&BTreeKey::TableRowId((19, Some(&rec))))
            .unwrap(),
        IOResult::Done(())
    ));

    // SYS_META_CF_ID (0) is exempt even for out-of-range rowids.
    let mut sys_cur = engine.open_cursor(3, false, true, 1, true).unwrap();
    assert!(matches!(
        sys_cur
            .insert(&BTreeKey::TableRowId((1, Some(&rec))))
            .unwrap(),
        IOResult::Done(())
    ));
    assert!(matches!(
        sys_cur
            .insert(&BTreeKey::TableRowId((999, Some(&rec))))
            .unwrap(),
        IOResult::Done(())
    ));

    engine.commit().unwrap();

    // Verify only in-range user keys exist after commit (rejected keys rolled back).
    let mut scan = engine.open_cursor(2, false, true, 1, true).unwrap();
    let mut rowids = Vec::new();
    let _ = scan.rewind().unwrap();
    while let IOResult::Done(Some(id)) = scan.rowid().unwrap() {
        rowids.push(id);
        let _ = scan.next().unwrap();
    }
    assert_eq!(rowids, vec![10, 19]);
}

#[test]
fn interleaved_key_layout_physical_adjacency_and_single_table_scans() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store, wal);
    const CF: u32 = 4;
    const PARENT_TID: u16 = 0x0400;
    const CHILD_TID: u16 = 0x0401;

    engine.register_binding(
        10,
        TableBinding {
            cf_id: CF,
            key_prefix: Vec::new(),
            table_id: PARENT_TID,
            is_index: false,
            has_rowid: false,
            key_specs: vec![KeySpec::asc()],
            col_types: Vec::new(),
            key_layout: KeyLayout::Interleaved { parent_pk_cols: 1 },
        },
    );
    engine.register_binding(
        11,
        TableBinding {
            cf_id: CF,
            key_prefix: Vec::new(),
            table_id: CHILD_TID,
            is_index: false,
            has_rowid: false,
            key_specs: vec![KeySpec::asc(), KeySpec::asc()],
            col_types: Vec::new(),
            key_layout: KeyLayout::Interleaved { parent_pk_cols: 1 },
        },
    );

    let mut parent = engine.open_cursor(10, false, false, 1, false).unwrap();
    let mut child = engine.open_cursor(11, false, false, 1, false).unwrap();

    for pid in [2i64, 1i64] {
        let rec = ImmutableRecord::from_values(&[Value::from_i64(pid)], 1).unwrap();
        let rec_ref = rec.as_record_ref();
        assert!(matches!(
            parent.insert(&BTreeKey::IndexKey(rec_ref)).unwrap(),
            IOResult::Done(())
        ));
    }
    for (pid, cid) in [(2i64, 5i64), (1i64, 20i64), (1i64, 10i64)] {
        let rec =
            ImmutableRecord::from_values(&[Value::from_i64(pid), Value::from_i64(cid)], 2).unwrap();
        let rec_ref = rec.as_record_ref();
        assert!(matches!(
            child.insert(&BTreeKey::IndexKey(rec_ref)).unwrap(),
            IOResult::Done(())
        ));
    }
    engine.commit().unwrap();

    // Verify exact physical order in CF 4:
    // parent(1) < child(1, 10) < child(1, 20) < parent(2) < child(2, 5)
    let raw_keys: Vec<Vec<u8>> = {
        let mut s = engine.state.lock().unwrap();
        let mut cur = s.lsm.cursor_cf(CF);
        let mut out = Vec::new();
        let mut step = cur.seek_ge(&[]).unwrap();
        while let morze_lsm::CursorStep::Ready(Some((k, _))) = step {
            out.push(k);
            step = cur.next().unwrap();
        }
        out
    };
    assert_eq!(raw_keys.len(), 5, "expected 5 interleaved keys in CF");
    let extract_tid = |k: &[u8]| -> (i64, u16) {
        let p_len = crate::memcmp::encoded_key_prefix_len_with_specs(k, 1, &[KeySpec::asc()])
            .expect("parent pk len");
        let pid = crate::memcmp::decode_single_i64(&k[..p_len]).expect("parent pk");
        let tid = u16::from_be_bytes([k[p_len], k[p_len + 1]]);
        (pid, tid)
    };
    let ordered: Vec<(i64, u16)> = raw_keys.iter().map(|k| extract_tid(k)).collect();
    assert_eq!(
        ordered,
        vec![
            (1, PARENT_TID),
            (1, CHILD_TID),
            (1, CHILD_TID),
            (2, PARENT_TID),
            (2, CHILD_TID),
        ]
    );

    // Single-table scans and counts must see only their own table_id.
    let mut p_scan = engine.open_cursor(10, false, false, 1, false).unwrap();
    assert!(matches!(p_scan.count().unwrap(), IOResult::Done(2)));
    let mut p_ids = Vec::new();
    let _ = p_scan.rewind().unwrap();
    while let IOResult::Done(Some(rec)) = p_scan.record().unwrap() {
        let vals = rec.get_values().unwrap();
        match vals[0] {
            ValueRef::Numeric(turso_core::Numeric::Integer(i)) => p_ids.push(i),
            _ => panic!("unexpected value"),
        }
        let _ = p_scan.next().unwrap();
    }
    assert_eq!(p_ids, vec![1, 2]);

    // Backward scan on parent.
    let mut p_rev = Vec::new();
    let _ = p_scan.last().unwrap();
    while let IOResult::Done(Some(rec)) = p_scan.record().unwrap() {
        let vals = rec.get_values().unwrap();
        match vals[0] {
            ValueRef::Numeric(turso_core::Numeric::Integer(i)) => p_rev.push(i),
            _ => panic!("unexpected value"),
        }
        let _ = p_scan.prev().unwrap();
    }
    assert_eq!(p_rev, vec![2, 1]);

    // Single-table scan and count on child.
    let mut c_scan = engine.open_cursor(11, false, false, 1, false).unwrap();
    assert!(matches!(c_scan.count().unwrap(), IOResult::Done(3)));
    let mut c_rows = Vec::new();
    let _ = c_scan.rewind().unwrap();
    while let IOResult::Done(Some(rec)) = c_scan.record().unwrap() {
        let vals = rec.get_values().unwrap();
        match (vals[0], vals[1]) {
            (
                ValueRef::Numeric(turso_core::Numeric::Integer(p)),
                ValueRef::Numeric(turso_core::Numeric::Integer(c)),
            ) => c_rows.push((p, c)),
            _ => panic!("unexpected child values"),
        }
        let _ = c_scan.next().unwrap();
    }
    assert_eq!(c_rows, vec![(1, 10), (1, 20), (2, 5)]);

    // Prefix seek on parent_id = 2 returns child(2, 5), skipping parent(2).
    let seek_rec = ImmutableRecord::from_values(&[Value::from_i64(2)], 1).unwrap();
    let seek_ref = seek_rec.as_record_ref();
    assert!(matches!(
        c_scan
            .seek(SeekKey::IndexKey(seek_ref), SeekOp::GE { eq_only: true })
            .unwrap(),
        IOResult::Done(SeekResult::Found)
    ));
    let vals = match c_scan.record().unwrap() {
        IOResult::Done(Some(r)) => r.get_values().unwrap(),
        _ => panic!("expected child row"),
    };
    assert!(matches!(
        (vals[0], vals[1]),
        (
            ValueRef::Numeric(turso_core::Numeric::Integer(2)),
            ValueRef::Numeric(turso_core::Numeric::Integer(5))
        )
    ));
}

#[test]
fn interleaved_rowid_cursor_decodes_rowid_correctly() {
    let store = Arc::new(InMemoryChunkStore::new());
    let wal = Arc::new(InMemoryWalSink::new());
    let engine = MorzeRowEngine::new(LsmConfig::default(), store, wal);
    const CF: u32 = 5;
    const PARENT_TID: u16 = 0x0400;

    engine.register_binding(
        20,
        TableBinding {
            cf_id: CF,
            key_prefix: Vec::new(),
            table_id: PARENT_TID,
            is_index: false,
            has_rowid: true,
            key_specs: vec![KeySpec::asc()],
            col_types: Vec::new(),
            key_layout: KeyLayout::Interleaved { parent_pk_cols: 1 },
        },
    );

    let mut cur = engine.open_cursor(20, false, true, 1, false).unwrap();
    for rid in [42i64, 7i64] {
        let rec = ImmutableRecord::from_values(&[Value::from_i64(rid)], 1).unwrap();
        assert!(matches!(
            cur.insert(&BTreeKey::TableRowId((rid, Some(&rec))))
                .unwrap(),
            IOResult::Done(())
        ));
    }
    engine.commit().unwrap();

    let mut scan = engine.open_cursor(20, false, true, 1, false).unwrap();
    let _ = scan.rewind().unwrap();
    let mut rowids = Vec::new();
    while let IOResult::Done(Some(rid)) = scan.rowid().unwrap() {
        rowids.push(rid);
        let _ = scan.next().unwrap();
    }
    assert_eq!(rowids, vec![7, 42]);
}
