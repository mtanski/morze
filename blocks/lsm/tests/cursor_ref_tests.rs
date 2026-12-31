use std::collections::BTreeMap;
use std::sync::Arc;

use morze_lsm::{
    BlockKind, ColumnType, ColumnValue, CompressionCodec, CursorStep, CursorStepRef, LsmConfig,
    LsmEngine, RowCodec, SstError, SstFooter, SstIndex, TableSchema,
};

struct PaxCodec {
    schema: TableSchema,
}

impl PaxCodec {
    fn new() -> Self {
        Self {
            schema: TableSchema {
                table_id: 1,
                columns: vec![ColumnType::Int64, ColumnType::Text],
            },
        }
    }

    fn encode_row(id: i64, text: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + 9 + 5 + text.len());
        out.push(2);
        out.push(1);
        out.extend_from_slice(&id.to_le_bytes());
        out.push(3);
        out.extend_from_slice(&(text.len() as u32).to_le_bytes());
        out.extend_from_slice(text.as_bytes());
        out
    }
}

impl RowCodec for PaxCodec {
    fn table_id_for_key(&self, key: &[u8]) -> Option<u16> {
        if key.starts_with(b"p/") {
            Some(1)
        } else {
            None
        }
    }

    fn schema(&self, table_id: u16) -> Option<&TableSchema> {
        if table_id == 1 {
            Some(&self.schema)
        } else {
            None
        }
    }

    fn decode_row<'a>(
        &self,
        table_id: u16,
        value: &'a [u8],
        out: &mut Vec<Option<ColumnValue<'a>>>,
    ) -> Result<(), SstError> {
        if table_id != 1 {
            return Err(SstError::InvalidEncoding("unknown table_id"));
        }
        if value.len() < 15 || value[0] != 2 || value[1] != 1 {
            return Err(SstError::InvalidEncoding("bad row header"));
        }
        let id = i64::from_le_bytes(
            value[2..10]
                .try_into()
                .map_err(|_| SstError::Truncated)?,
        );
        if value[10] != 3 {
            return Err(SstError::InvalidEncoding("expected text column"));
        }
        let len = u32::from_le_bytes(
            value[11..15]
                .try_into()
                .map_err(|_| SstError::Truncated)?,
        ) as usize;
        let end = 15usize
            .checked_add(len)
            .ok_or(SstError::Truncated)?;
        let bytes = value.get(15..end).ok_or(SstError::Truncated)?;
        let s = std::str::from_utf8(bytes)
            .map_err(|_| SstError::InvalidEncoding("invalid utf8"))?;
        out.push(Some(ColumnValue::Int64(id)));
        out.push(Some(ColumnValue::Text(s)));
        Ok(())
    }

    fn encode_row(
        &self,
        table_id: u16,
        cols: &[Option<ColumnValue<'_>>],
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        if table_id != 1 || cols.len() != 2 {
            return Err(SstError::InvalidEncoding("bad pax encode_row input"));
        }
        let id = match cols[0] {
            Some(ColumnValue::Int64(v)) => v,
            _ => return Err(SstError::InvalidEncoding("expected Int64 id")),
        };
        let text = match cols[1] {
            Some(ColumnValue::Text(s)) => s,
            _ => return Err(SstError::InvalidEncoding("expected Text col")),
        };
        out.extend_from_slice(&PaxCodec::encode_row(id, text));
        Ok(())
    }
}

fn sst_has_block_kind(sst_bytes: &[u8], expected: BlockKind) -> bool {
    let footer_start = sst_bytes.len() - morze_lsm::SST_FOOTER_SIZE;
    let footer = SstFooter::decode(&sst_bytes[footer_start..]).expect("footer decodes");
    let idx_start = footer.index_off as usize;
    let idx_end = idx_start + footer.index_len as usize;
    let index = SstIndex::decode(&sst_bytes[idx_start..idx_end]).expect("index decodes");
    let mut found = false;
    for entry in index.entries() {
        let start = entry.offset as usize;
        let end = start + entry.len as usize;
        let block = morze_lsm::SstBlock::decode(&sst_bytes[start..end]).expect("block decodes");
        if block.block_kind() == expected {
            found = true;
            break;
        }
    }
    found
}

fn resolve_owned(
    engine: &mut LsmEngine,
    chunks: &BTreeMap<u128, Vec<u8>>,
    step_fn: impl Fn(&mut morze_lsm::LsmCursor<'_>) -> Result<CursorStep, morze_lsm::LsmError>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    loop {
        let step = {
            let mut cursor = engine.cursor();
            step_fn(&mut cursor).expect("cursor step succeeds")
        };
        match step {
            CursorStep::Ready(entry) => return entry,
            CursorStep::NeedMeta {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                let bytes = chunks.get(&chunk_id).expect("chunk exists");
                let start = offset as usize;
                let end = start + len as usize;
                engine
                    .on_meta_loaded(sst_id, &bytes[start..end])
                    .expect("meta loads");
            }
            CursorStep::NeedBlock {
                sst_id,
                chunk_id,
                offset,
                len,
            } => {
                let bytes = chunks.get(&chunk_id).expect("chunk exists");
                let start = offset as usize;
                let end = start + len as usize;
                engine
                    .on_block_loaded(sst_id, offset, &bytes[start..end])
                    .expect("block loads");
            }
        }
    }
}

fn scan_forward_owned(
    engine: &mut LsmEngine,
    chunks: &BTreeMap<u128, Vec<u8>>,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut first = true;
    loop {
        let mut loaded_meta = None;
        let mut loaded_block = None;
        let res = {
            let mut cursor = engine.cursor();
            if first {
                match cursor.first().expect("first succeeds") {
                    CursorStep::Ready(v) => Some(v),
                    CursorStep::NeedMeta {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => {
                        loaded_meta = Some((sst_id, chunk_id, offset, len));
                        None
                    }
                    CursorStep::NeedBlock {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => {
                        loaded_block = Some((sst_id, chunk_id, offset, len));
                        None
                    }
                }
            } else {
                let prev_key = out.last().map(|(k, _)| k.clone()).expect("has prev");
                let mut sought = false;
                loop {
                    let step = if !sought {
                        cursor.seek_ge(&prev_key).expect("seek_ge succeeds")
                    } else {
                        cursor.next().expect("next succeeds")
                    };
                    match step {
                        CursorStep::Ready(Some((k, _))) if k == prev_key && !sought => {
                            sought = true;
                        }
                        CursorStep::Ready(v) => break Some(v),
                        CursorStep::NeedMeta {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => {
                            loaded_meta = Some((sst_id, chunk_id, offset, len));
                            break None;
                        }
                        CursorStep::NeedBlock {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => {
                            loaded_block = Some((sst_id, chunk_id, offset, len));
                            break None;
                        }
                    }
                }
            }
        };
        if let Some((sst_id, chunk_id, offset, len)) = loaded_meta {
            let bytes = chunks.get(&chunk_id).expect("chunk exists");
            engine
                .on_meta_loaded(sst_id, &bytes[offset as usize..(offset as usize + len as usize)])
                .expect("meta loads");
            continue;
        }
        if let Some((sst_id, chunk_id, offset, len)) = loaded_block {
            let bytes = chunks.get(&chunk_id).expect("chunk exists");
            engine
                .on_block_loaded(
                    sst_id,
                    offset,
                    &bytes[offset as usize..(offset as usize + len as usize)],
                )
                .expect("block loads");
            continue;
        }
        match res.flatten() {
            Some(kv) => {
                first = false;
                out.push(kv);
            }
            None => break,
        }
    }
    out
}

fn scan_reverse_owned(
    engine: &mut LsmEngine,
    chunks: &BTreeMap<u128, Vec<u8>>,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut first = true;
    loop {
        let mut loaded_meta = None;
        let mut loaded_block = None;
        let res = {
            let mut cursor = engine.cursor();
            if first {
                match cursor.last().expect("last succeeds") {
                    CursorStep::Ready(v) => Some(v),
                    CursorStep::NeedMeta {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => {
                        loaded_meta = Some((sst_id, chunk_id, offset, len));
                        None
                    }
                    CursorStep::NeedBlock {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => {
                        loaded_block = Some((sst_id, chunk_id, offset, len));
                        None
                    }
                }
            } else {
                let prev_key = out.last().map(|(k, _)| k.clone()).expect("has prev");
                match cursor.seek_lt(&prev_key).expect("seek_lt succeeds") {
                    CursorStep::Ready(v) => Some(v),
                    CursorStep::NeedMeta {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => {
                        loaded_meta = Some((sst_id, chunk_id, offset, len));
                        None
                    }
                    CursorStep::NeedBlock {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => {
                        loaded_block = Some((sst_id, chunk_id, offset, len));
                        None
                    }
                }
            }
        };
        if let Some((sst_id, chunk_id, offset, len)) = loaded_meta {
            let bytes = chunks.get(&chunk_id).expect("chunk exists");
            engine
                .on_meta_loaded(sst_id, &bytes[offset as usize..(offset as usize + len as usize)])
                .expect("meta loads");
            continue;
        }
        if let Some((sst_id, chunk_id, offset, len)) = loaded_block {
            let bytes = chunks.get(&chunk_id).expect("chunk exists");
            engine
                .on_block_loaded(
                    sst_id,
                    offset,
                    &bytes[offset as usize..(offset as usize + len as usize)],
                )
                .expect("block loads");
            continue;
        }
        match res.flatten() {
            Some(kv) => {
                first = false;
                out.push(kv);
            }
            None => break,
        }
    }
    out
}

fn scan_forward_ref(
    engine: &mut LsmEngine,
    chunks: &BTreeMap<u128, Vec<u8>>,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut first = true;
    loop {
        let mut loaded_meta = None;
        let mut loaded_block = None;
        let res = {
            let mut cursor = engine.cursor();
            assert_eq!(cursor.current_ref(), None);
            if first {
                match cursor.first_ref().expect("first_ref succeeds") {
                    CursorStepRef::Ready(Some(entry)) => {
                        let kv = (entry.key.to_vec(), entry.value.to_vec());
                        assert_eq!(
                            cursor.current_ref().map(|e| (e.key, e.value)),
                            Some((kv.0.as_slice(), kv.1.as_slice()))
                        );
                        Some(Some(kv))
                    }
                    CursorStepRef::Ready(None) => {
                        assert_eq!(cursor.current_ref(), None);
                        Some(None)
                    }
                    CursorStepRef::NeedMeta {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => {
                        loaded_meta = Some((sst_id, chunk_id, offset, len));
                        None
                    }
                    CursorStepRef::NeedBlock {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => {
                        loaded_block = Some((sst_id, chunk_id, offset, len));
                        None
                    }
                }
            } else {
                let prev_key = out.last().map(|(k, _)| k.clone()).expect("has prev");
                let mut sought = false;
                loop {
                    let step = if !sought {
                        cursor.seek_ge_ref(&prev_key).expect("seek_ge_ref succeeds")
                    } else {
                        cursor.next_ref().expect("next_ref succeeds")
                    };
                    match step {
                        CursorStepRef::Ready(Some(entry))
                            if entry.key == prev_key.as_slice() && !sought =>
                        {
                            let kv = (entry.key.to_vec(), entry.value.to_vec());
                            assert_eq!(
                                cursor.current_ref().map(|e| (e.key, e.value)),
                                Some((kv.0.as_slice(), kv.1.as_slice()))
                            );
                            sought = true;
                        }
                        CursorStepRef::Ready(Some(entry)) => {
                            let kv = (entry.key.to_vec(), entry.value.to_vec());
                            assert_eq!(
                                cursor.current_ref().map(|e| (e.key, e.value)),
                                Some((kv.0.as_slice(), kv.1.as_slice()))
                            );
                            break Some(Some(kv));
                        }
                        CursorStepRef::Ready(None) => {
                            assert_eq!(cursor.current_ref(), None);
                            break Some(None);
                        }
                        CursorStepRef::NeedMeta {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => {
                            loaded_meta = Some((sst_id, chunk_id, offset, len));
                            break None;
                        }
                        CursorStepRef::NeedBlock {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => {
                            loaded_block = Some((sst_id, chunk_id, offset, len));
                            break None;
                        }
                    }
                }
            }
        };
        if let Some((sst_id, chunk_id, offset, len)) = loaded_meta {
            let bytes = chunks.get(&chunk_id).expect("chunk exists");
            engine
                .on_meta_loaded(sst_id, &bytes[offset as usize..(offset as usize + len as usize)])
                .expect("meta loads");
            continue;
        }
        if let Some((sst_id, chunk_id, offset, len)) = loaded_block {
            let bytes = chunks.get(&chunk_id).expect("chunk exists");
            engine
                .on_block_loaded(
                    sst_id,
                    offset,
                    &bytes[offset as usize..(offset as usize + len as usize)],
                )
                .expect("block loads");
            continue;
        }
        match res.flatten() {
            Some(kv) => {
                first = false;
                out.push(kv);
            }
            None => break,
        }
    }
    out
}

fn scan_reverse_ref(
    engine: &mut LsmEngine,
    chunks: &BTreeMap<u128, Vec<u8>>,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut first = true;
    loop {
        let mut loaded_meta = None;
        let mut loaded_block = None;
        let res = {
            let mut cursor = engine.cursor();
            assert_eq!(cursor.current_ref(), None);
            if first {
                match cursor.last_ref().expect("last_ref succeeds") {
                    CursorStepRef::Ready(Some(entry)) => {
                        let kv = (entry.key.to_vec(), entry.value.to_vec());
                        assert_eq!(
                            cursor.current_ref().map(|e| (e.key, e.value)),
                            Some((kv.0.as_slice(), kv.1.as_slice()))
                        );
                        Some(Some(kv))
                    }
                    CursorStepRef::Ready(None) => {
                        assert_eq!(cursor.current_ref(), None);
                        Some(None)
                    }
                    CursorStepRef::NeedMeta {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => {
                        loaded_meta = Some((sst_id, chunk_id, offset, len));
                        None
                    }
                    CursorStepRef::NeedBlock {
                        sst_id,
                        chunk_id,
                        offset,
                        len,
                    } => {
                        loaded_block = Some((sst_id, chunk_id, offset, len));
                        None
                    }
                }
            } else {
                let prev_key = out.last().map(|(k, _)| k.clone()).expect("has prev");
                let mut sought = false;
                loop {
                    let step = if !sought {
                        cursor.seek_ge_ref(&prev_key).expect("seek_ge_ref succeeds")
                    } else {
                        cursor.prev_ref().expect("prev_ref succeeds")
                    };
                    match step {
                        CursorStepRef::Ready(Some(entry))
                            if entry.key == prev_key.as_slice() && !sought =>
                        {
                            let kv = (entry.key.to_vec(), entry.value.to_vec());
                            assert_eq!(
                                cursor.current_ref().map(|e| (e.key, e.value)),
                                Some((kv.0.as_slice(), kv.1.as_slice()))
                            );
                            sought = true;
                        }
                        CursorStepRef::Ready(Some(entry)) => {
                            let kv = (entry.key.to_vec(), entry.value.to_vec());
                            assert_eq!(
                                cursor.current_ref().map(|e| (e.key, e.value)),
                                Some((kv.0.as_slice(), kv.1.as_slice()))
                            );
                            break Some(Some(kv));
                        }
                        CursorStepRef::Ready(None) => {
                            assert_eq!(cursor.current_ref(), None);
                            break Some(None);
                        }
                        CursorStepRef::NeedMeta {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => {
                            loaded_meta = Some((sst_id, chunk_id, offset, len));
                            break None;
                        }
                        CursorStepRef::NeedBlock {
                            sst_id,
                            chunk_id,
                            offset,
                            len,
                        } => {
                            loaded_block = Some((sst_id, chunk_id, offset, len));
                            break None;
                        }
                    }
                }
            }
        };
        if let Some((sst_id, chunk_id, offset, len)) = loaded_meta {
            let bytes = chunks.get(&chunk_id).expect("chunk exists");
            engine
                .on_meta_loaded(sst_id, &bytes[offset as usize..(offset as usize + len as usize)])
                .expect("meta loads");
            continue;
        }
        if let Some((sst_id, chunk_id, offset, len)) = loaded_block {
            let bytes = chunks.get(&chunk_id).expect("chunk exists");
            engine
                .on_block_loaded(
                    sst_id,
                    offset,
                    &bytes[offset as usize..(offset as usize + len as usize)],
                )
                .expect("block loads");
            continue;
        }
        match res.flatten() {
            Some(kv) => {
                first = false;
                out.push(kv);
            }
            None => break,
        }
    }
    out
}

fn resolve_ref(
    engine: &mut LsmEngine,
    chunks: &BTreeMap<u128, Vec<u8>>,
    step_fn: impl for<'a, 'b> Fn(
        &'a mut morze_lsm::LsmCursor<'b>,
    ) -> Result<CursorStepRef<'a>, morze_lsm::LsmError>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    loop {
        let mut loaded_meta = None;
        let mut loaded_block = None;
        let res = {
            let mut cursor = engine.cursor();
            match step_fn(&mut cursor).expect("cursor ref step succeeds") {
                CursorStepRef::Ready(Some(entry)) => {
                    let kv = (entry.key.to_vec(), entry.value.to_vec());
                    assert_eq!(
                        cursor.current_ref().map(|e| (e.key, e.value)),
                        Some((kv.0.as_slice(), kv.1.as_slice()))
                    );
                    Some(Some(kv))
                }
                CursorStepRef::Ready(None) => {
                    assert_eq!(cursor.current_ref(), None);
                    Some(None)
                }
                CursorStepRef::NeedMeta {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    loaded_meta = Some((sst_id, chunk_id, offset, len));
                    None
                }
                CursorStepRef::NeedBlock {
                    sst_id,
                    chunk_id,
                    offset,
                    len,
                } => {
                    loaded_block = Some((sst_id, chunk_id, offset, len));
                    None
                }
            }
        };
        if let Some((sst_id, chunk_id, offset, len)) = loaded_meta {
            let bytes = chunks.get(&chunk_id).expect("chunk exists");
            engine
                .on_meta_loaded(sst_id, &bytes[offset as usize..(offset as usize + len as usize)])
                .expect("meta loads");
            continue;
        }
        if let Some((sst_id, chunk_id, offset, len)) = loaded_block {
            let bytes = chunks.get(&chunk_id).expect("chunk exists");
            engine
                .on_block_loaded(
                    sst_id,
                    offset,
                    &bytes[offset as usize..(offset as usize + len as usize)],
                )
                .expect("block loads");
            continue;
        }
        return res.flatten();
    }
}

#[test]
fn cursor_ref_matches_owned_across_memtable_raw_and_pax_ssts() {
    let mut cfg = LsmConfig::default();
    cfg.block_size = 256;
    cfg.level_compression = vec![CompressionCodec::None];
    let mut engine = LsmEngine::new(cfg);
    let mut chunks = BTreeMap::new();
    let mut expected: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut lsn = 1u64;

    // 1. Flush a RawKv SST (no row codec registered yet).
    for i in 0..10 {
        let k = format!("k/{i:02}").into_bytes();
        let v = format!("raw_v{i:02}").into_bytes();
        engine.put(k.clone(), v.clone(), lsn);
        expected.insert(k, v);
        lsn += 1;
    }
    engine.put(b"p/00".to_vec(), PaxCodec::encode_row(0, "old_raw"), lsn);
    expected.insert(b"p/00".to_vec(), PaxCodec::encode_row(0, "old_raw"));
    lsn += 1;
    engine.put(b"p/01".to_vec(), PaxCodec::encode_row(1, "deleted_by_pax"), lsn);
    expected.insert(b"p/01".to_vec(), PaxCodec::encode_row(1, "deleted_by_pax"));
    lsn += 1;

    engine.freeze_memtable();
    let (raw_meta, raw_bytes) = engine.build_l0_sst(100).expect("build raw sst");
    assert!(sst_has_block_kind(&raw_bytes, BlockKind::RawKv));
    chunks.insert(raw_meta.chunk_id_128(), raw_bytes);
    engine.commit_flush(raw_meta, lsn);

    // 2. Register RowCodec and flush a ColumnarPax SST (shadowing + tombstone).
    engine.register_cf_row_codec(0, Arc::new(PaxCodec::new()));
    for i in 0..8 {
        let k = format!("p/{i:02}").into_bytes();
        let v = PaxCodec::encode_row(i, &format!("pax_row_{i:02}"));
        if i == 1 {
            // Tombstone in newer PAX SST hides older RawKv SST entry.
            engine.delete(k.clone(), lsn);
            expected.remove(&k);
        } else {
            engine.put(k.clone(), v.clone(), lsn);
            expected.insert(k, v);
        }
        lsn += 1;
    }
    engine.freeze_memtable();
    let (pax_meta, pax_bytes) = engine.build_l0_sst(200).expect("build pax sst");
    assert!(sst_has_block_kind(&pax_bytes, BlockKind::ColumnarPax));
    chunks.insert(pax_meta.chunk_id_128(), pax_bytes);
    engine.commit_flush(pax_meta, lsn);

    // 3. Add active MemTable entries: new key, shadow RawKv, shadow PAX, tombstones.
    engine.put(b"a/00".to_vec(), b"mem_first".to_vec(), lsn);
    expected.insert(b"a/00".to_vec(), b"mem_first".to_vec());
    lsn += 1;

    engine.put(b"k/04".to_vec(), b"mem_shadow_raw".to_vec(), lsn);
    expected.insert(b"k/04".to_vec(), b"mem_shadow_raw".to_vec());
    lsn += 1;

    engine.delete(b"k/07".to_vec(), lsn);
    expected.remove(b"k/07".as_slice());
    lsn += 1;

    let pax_shadow = PaxCodec::encode_row(3, "mem_shadow_pax");
    engine.put(b"p/03".to_vec(), pax_shadow.clone(), lsn);
    expected.insert(b"p/03".to_vec(), pax_shadow);
    lsn += 1;

    engine.delete(b"p/05".to_vec(), lsn);
    expected.remove(b"p/05".as_slice());
    lsn += 1;

    engine.put(b"z/99".to_vec(), b"mem_last".to_vec(), lsn);
    expected.insert(b"z/99".to_vec(), b"mem_last".to_vec());

    let expected_fwd: Vec<(Vec<u8>, Vec<u8>)> = expected.into_iter().collect();
    let expected_rev: Vec<(Vec<u8>, Vec<u8>)> = expected_fwd.iter().cloned().rev().collect();

    // Forward scans: cold cache on ref API first to verify NeedMeta / NeedBlock handling.
    let fwd_ref = scan_forward_ref(&mut engine, &chunks);
    let fwd_owned = scan_forward_owned(&mut engine, &chunks);
    assert_eq!(fwd_ref, expected_fwd);
    assert_eq!(fwd_owned, expected_fwd);

    // Reverse scans: verify prev_ref / last_ref match owned API.
    let rev_ref = scan_reverse_ref(&mut engine, &chunks);
    let rev_owned = scan_reverse_owned(&mut engine, &chunks);
    assert_eq!(rev_ref, expected_rev);
    assert_eq!(rev_owned, expected_rev);

    // Point seeks: exact hits, tombstoned keys, gaps, boundaries.
    let probes: &[&[u8]] = &[
        b"",
        b"a/00",
        b"a/01",
        b"k/00",
        b"k/04",
        b"k/07",
        b"k/99",
        b"p/00",
        b"p/01",
        b"p/03",
        b"p/05",
        b"p/07",
        b"p/08",
        b"z/99",
        b"zz",
    ];
    for probe in probes {
        let ge_owned = resolve_owned(&mut engine, &chunks, |c| c.seek_ge(probe));
        let ge_ref = resolve_ref(&mut engine, &chunks, |c| c.seek_ge_ref(probe));
        assert_eq!(ge_ref, ge_owned, "seek_ge mismatch for {:?}", probe);

        let lt_owned = resolve_owned(&mut engine, &chunks, |c| c.seek_lt(probe));
        let lt_ref = resolve_ref(&mut engine, &chunks, |c| c.seek_lt_ref(probe));
        assert_eq!(lt_ref, lt_owned, "seek_lt mismatch for {:?}", probe);
    }

    // Verify in-place forward + reverse single-cursor traversal without re-seeking.
    let mut cursor = engine.cursor();
    let mut single_fwd = Vec::new();
    match cursor.first_ref().expect("first_ref") {
        CursorStepRef::Ready(Some(e)) => single_fwd.push((e.key.to_vec(), e.value.to_vec())),
        other => panic!("expected Ready(Some), got {:?}", other),
    }
    while let CursorStepRef::Ready(Some(e)) = cursor.next_ref().expect("next_ref") {
        let kv = (e.key.to_vec(), e.value.to_vec());
        assert_eq!(
            cursor.current_ref().map(|c| (c.key, c.value)),
            Some((kv.0.as_slice(), kv.1.as_slice()))
        );
        single_fwd.push(kv);
    }
    assert_eq!(cursor.current_ref(), None);
    assert_eq!(single_fwd, expected_fwd);

    let mut single_rev = Vec::new();
    match cursor.last_ref().expect("last_ref") {
        CursorStepRef::Ready(Some(e)) => single_rev.push((e.key.to_vec(), e.value.to_vec())),
        other => panic!("expected Ready(Some), got {:?}", other),
    }
    while let CursorStepRef::Ready(Some(e)) = cursor.prev_ref().expect("prev_ref") {
        let kv = (e.key.to_vec(), e.value.to_vec());
        assert_eq!(
            cursor.current_ref().map(|c| (c.key, c.value)),
            Some((kv.0.as_slice(), kv.1.as_slice()))
        );
        single_rev.push(kv);
    }
    assert_eq!(cursor.current_ref(), None);
    assert_eq!(single_rev, expected_rev);
}
