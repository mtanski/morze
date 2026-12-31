use std::collections::BTreeMap;
use std::sync::Arc;

use morze_lsm::{
    BlockKind, ColumnType, ColumnValue, CompressionCodec, LsmConfig, LsmEngine, OwnedColumnValue,
    RowCodec, SstBlock, SstBuilder, SstError, SstFooter, SstIndex, TableSchema, ValueEntry,
    DEFAULT_BLOCK_SIZE, MAX_BLOCK_ROWS, SST_FOOTER_SIZE, SST_VERSION,
};

struct TestRowCodec {
    schemas: BTreeMap<u16, TableSchema>,
}

impl TestRowCodec {
    fn new() -> Self {
        let mut schemas = BTreeMap::new();
        schemas.insert(
            1,
            TableSchema {
                table_id: 1,
                columns: vec![ColumnType::Int64, ColumnType::Text, ColumnType::Float64],
            },
        );
        schemas.insert(
            2,
            TableSchema {
                table_id: 2,
                columns: vec![ColumnType::Int64, ColumnType::Int64, ColumnType::Blob],
            },
        );
        Self { schemas }
    }

    fn encode_parent_value(id: i64, name: Option<&str>, score: Option<f64>) -> Vec<u8> {
        let mut out = Vec::new();
        let cols = [
            Some(ColumnValue::Int64(id)),
            name.map(ColumnValue::Text),
            score.map(ColumnValue::Float64),
        ];
        encode_simple_row(&cols, &mut out);
        out
    }

    fn encode_child_value(parent_id: i64, seq: i64, payload: Option<&[u8]>) -> Vec<u8> {
        let mut out = Vec::new();
        let cols = [
            Some(ColumnValue::Int64(parent_id)),
            Some(ColumnValue::Int64(seq)),
            payload.map(ColumnValue::Blob),
        ];
        encode_simple_row(&cols, &mut out);
        out
    }
}

fn encode_simple_row(cols: &[Option<ColumnValue<'_>>], out: &mut Vec<u8>) {
    out.push(cols.len() as u8);
    for col in cols {
        match col {
            None => out.push(0),
            Some(ColumnValue::Int64(v)) => {
                out.push(1);
                out.extend_from_slice(&v.to_le_bytes());
            }
            Some(ColumnValue::Float64(v)) => {
                out.push(2);
                out.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            Some(ColumnValue::Text(s)) => {
                out.push(3);
                out.extend_from_slice(&(s.len() as u32).to_le_bytes());
                out.extend_from_slice(s.as_bytes());
            }
            Some(ColumnValue::Blob(b)) => {
                out.push(4);
                out.extend_from_slice(&(b.len() as u32).to_le_bytes());
                out.extend_from_slice(b);
            }
        }
    }
}

impl RowCodec for TestRowCodec {
    fn table_id_for_key(&self, key: &[u8]) -> Option<u16> {
        if key.starts_with(b"t1/") {
            Some(1)
        } else if key.starts_with(b"t2/") {
            Some(2)
        } else {
            None
        }
    }

    fn schema(&self, table_id: u16) -> Option<&TableSchema> {
        self.schemas.get(&table_id)
    }

    fn decode_row<'a>(
        &self,
        table_id: u16,
        value: &'a [u8],
        out: &mut Vec<Option<ColumnValue<'a>>>,
    ) -> Result<(), SstError> {
        let schema = self
            .schemas
            .get(&table_id)
            .ok_or(SstError::InvalidEncoding("unknown table_id"))?;
        if value.is_empty() {
            return Err(SstError::Truncated);
        }
        let count = value[0] as usize;
        if count != schema.columns.len() {
            return Err(SstError::InvalidEncoding("row column count mismatch"));
        }
        let mut cur = 1usize;
        for c in 0..count {
            let tag = *value.get(cur).ok_or(SstError::Truncated)?;
            cur += 1;
            match tag {
                0 => out.push(None),
                1 => {
                    let s = value.get(cur..cur + 8).ok_or(SstError::Truncated)?;
                    cur += 8;
                    let v = i64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
                    if schema.columns[c] != ColumnType::Int64 {
                        return Err(SstError::InvalidEncoding("type mismatch"));
                    }
                    out.push(Some(ColumnValue::Int64(v)));
                }
                2 => {
                    let s = value.get(cur..cur + 8).ok_or(SstError::Truncated)?;
                    cur += 8;
                    let bits = u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
                    if schema.columns[c] != ColumnType::Float64 {
                        return Err(SstError::InvalidEncoding("type mismatch"));
                    }
                    out.push(Some(ColumnValue::Float64(f64::from_bits(bits))));
                }
                3 => {
                    let ls = value.get(cur..cur + 4).ok_or(SstError::Truncated)?;
                    cur += 4;
                    let len = u32::from_le_bytes([ls[0], ls[1], ls[2], ls[3]]) as usize;
                    let bs = value.get(cur..cur + len).ok_or(SstError::Truncated)?;
                    cur += len;
                    let text = std::str::from_utf8(bs)
                        .map_err(|_| SstError::InvalidEncoding("invalid utf-8"))?;
                    if schema.columns[c] != ColumnType::Text {
                        return Err(SstError::InvalidEncoding("type mismatch"));
                    }
                    out.push(Some(ColumnValue::Text(text)));
                }
                4 => {
                    let ls = value.get(cur..cur + 4).ok_or(SstError::Truncated)?;
                    cur += 4;
                    let len = u32::from_le_bytes([ls[0], ls[1], ls[2], ls[3]]) as usize;
                    let bs = value.get(cur..cur + len).ok_or(SstError::Truncated)?;
                    cur += len;
                    if schema.columns[c] != ColumnType::Blob {
                        return Err(SstError::InvalidEncoding("type mismatch"));
                    }
                    out.push(Some(ColumnValue::Blob(bs)));
                }
                _ => return Err(SstError::InvalidEncoding("unknown row value tag")),
            }
        }
        if cur != value.len() {
            return Err(SstError::InvalidEncoding("trailing row bytes"));
        }
        Ok(())
    }

    fn encode_row(
        &self,
        _table_id: u16,
        cols: &[Option<ColumnValue<'_>>],
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        encode_simple_row(cols, out);
        Ok(())
    }
}

fn build_interleaved_rows() -> Vec<(Vec<u8>, ValueEntry)> {
    let mut rows = Vec::new();
    for p in 0..40i64 {
        let pk = format!("t1/parent/{p:04}").into_bytes();
        let name = if p % 5 == 0 {
            None
        } else {
            Some(format!("parent_{p}"))
        };
        let score = if p % 7 == 0 { None } else { Some(p as f64 * 1.5) };
        let val = if p == 13 {
            ValueEntry::Tombstone
        } else {
            ValueEntry::Put(TestRowCodec::encode_parent_value(p, name.as_deref(), score))
        };
        rows.push((pk, val));
    }
    for p in 0..20i64 {
        for c in 0..3i64 {
            let ck = format!("t2/parent/{p:04}/child/{c:02}").into_bytes();
            let payload = if (p + c) % 4 == 0 {
                None
            } else {
                Some(vec![0xab; (c as usize + 1) * 4])
            };
            let val = if p == 5 && c == 1 {
                ValueEntry::Tombstone
            } else {
                ValueEntry::Put(TestRowCodec::encode_child_value(p, c, payload.as_deref()))
            };
            rows.push((ck, val));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

#[test]
fn raw_kv_round_trip_tombstones_all_tombstone_and_empty() {
    assert_eq!(SST_VERSION, 3);
    assert_eq!(DEFAULT_BLOCK_SIZE, 32 * 1024);

    // 1. Empty block.
    let mut buf = Vec::new();
    SstBlock::encode_into(&[], &mut buf);
    let empty = SstBlock::decode(&buf).unwrap();
    assert_eq!(empty.block_kind(), BlockKind::RawKv);
    assert!(empty.is_empty());
    assert_eq!(empty.to_entries(), vec![]);

    // 2. All-tombstone block.
    let all_tombs = vec![
        (b"prefix/a".to_vec(), ValueEntry::Tombstone),
        (b"prefix/b".to_vec(), ValueEntry::Tombstone),
        (b"prefix/c".to_vec(), ValueEntry::Tombstone),
    ];
    buf.clear();
    SstBlock::encode_into_compressed(&all_tombs, CompressionCodec::Lz4, &mut buf);
    let tomb_block = SstBlock::decode(&buf).unwrap();
    assert_eq!(tomb_block.block_kind(), BlockKind::RawKv);
    assert_eq!(tomb_block.to_entries(), all_tombs);
    assert_eq!(tomb_block.get(b"prefix/b"), Some(ValueEntry::Tombstone));

    // 3. Mixed live + tombstones with prefix-delta keys.
    let mixed: Vec<(Vec<u8>, ValueEntry)> = (0..64usize)
        .map(|i| {
            let k = format!("raw/namespace/key/{i:04}").into_bytes();
            let v = if i % 3 == 0 {
                ValueEntry::Tombstone
            } else {
                ValueEntry::Put(format!("val_{i}").into_bytes())
            };
            (k, v)
        })
        .collect();
    buf.clear();
    SstBlock::encode_into_compressed(&mixed, CompressionCodec::Zstd, &mut buf);
    let decoded = SstBlock::decode(&buf).unwrap();
    assert_eq!(decoded.block_kind(), BlockKind::RawKv);
    assert_eq!(decoded.to_entries(), mixed);
}

#[test]
fn columnar_pax_interleaved_round_trip_and_projection() {
    let codec = Arc::new(TestRowCodec::new());
    let rows = build_interleaved_rows();

    let mut builder = SstBuilder::with_options(DEFAULT_BLOCK_SIZE, 10, CompressionCodec::Lz4)
        .with_row_codec(Some(codec.clone()));
    for (k, v) in &rows {
        builder.add(k.clone(), v.clone()).unwrap();
    }
    let built = builder.finish().unwrap();

    let idx = SstIndex::decode(
        &built.bytes[built.index_off as usize..(built.index_off as usize + built.index_len as usize)],
    )
    .unwrap();
    assert_eq!(idx.schemas().len(), 2);
    assert_eq!(idx.schemas()[0].table_id, 1);
    assert_eq!(idx.schemas()[1].table_id, 2);

    assert_eq!(idx.entries().len(), 1);
    let ie = &idx.entries()[0];
    let block_bytes = &built.bytes[ie.offset as usize..(ie.offset as usize + ie.len as usize)];

    // Decode without codec -> ColumnarPax metadata + get_projected work directly.
    let pax_only = SstBlock::decode(block_bytes).unwrap();
    assert_eq!(pax_only.block_kind(), BlockKind::ColumnarPax);

    // Project only column 1 (Text name) for a parent row.
    let k_parent = b"t1/parent/0003";
    let (tid, cols) = pax_only
        .get_projected(k_parent, 0b010, codec.as_ref())
        .unwrap()
        .expect("live parent row");
    assert_eq!(tid, 1);
    assert_eq!(cols.len(), 3);
    assert!(cols[0].is_none());
    assert_eq!(cols[1], Some(OwnedColumnValue::Text("parent_3".to_owned())));
    assert!(cols[2].is_none());

    // Project columns 0 and 2 for a child row with non-null Blob payload.
    let k_child = b"t2/parent/0001/child/02";
    let (tid, cols) = pax_only
        .get_projected(k_child, 0b101, codec.as_ref())
        .unwrap()
        .expect("live child row");
    assert_eq!(tid, 2);
    assert_eq!(cols[0], Some(OwnedColumnValue::Int64(1)));
    assert!(cols[1].is_none());
    assert_eq!(cols[2], Some(OwnedColumnValue::Blob(vec![0xab; 12])));

    // Tombstone and absent keys return Ok(None).
    assert_eq!(
        pax_only
            .get_projected(b"t1/parent/0013", 0b111, codec.as_ref())
            .unwrap(),
        None
    );
    assert_eq!(
        pax_only
            .get_projected(b"t1/parent/9999", 0b111, codec.as_ref())
            .unwrap(),
        None
    );

    // Decode with codec -> lazy per-row decode matches input without inflating cache footprint.
    let full = SstBlock::decode_with_codec(block_bytes, codec.clone()).unwrap();
    assert_eq!(full.block_kind(), BlockKind::ColumnarPax);
    assert_eq!(
        full.estimated_bytes(),
        pax_only.estimated_bytes(),
        "lazy ColumnarPax decode must not materialize decoded_values into SstBlock"
    );
    assert_eq!(full.to_entries(), rows);
    for (k, v) in &rows {
        assert_eq!(full.get(k), Some(v.clone()));
    }
}

#[test]
fn unknown_table_id_falls_back_to_raw_kv() {
    let codec = Arc::new(TestRowCodec::new());
    let mut builder = SstBuilder::new(DEFAULT_BLOCK_SIZE).with_row_codec(Some(codec.clone()));

    let rows = vec![
        (
            b"t1/parent/0001".to_vec(),
            ValueEntry::Put(TestRowCodec::encode_parent_value(1, Some("a"), Some(1.0))),
        ),
        (b"unknown/raw/key".to_vec(), ValueEntry::Put(b"arbitrary".to_vec())),
    ];
    for (k, v) in &rows {
        builder.add(k.clone(), v.clone()).unwrap();
    }
    let built = builder.finish().unwrap();
    let idx = SstIndex::decode(
        &built.bytes[built.index_off as usize..(built.index_off as usize + built.index_len as usize)],
    )
    .unwrap();
    assert!(idx.schemas().is_empty());

    let ie = &idx.entries()[0];
    let block_bytes = &built.bytes[ie.offset as usize..(ie.offset as usize + ie.len as usize)];
    let block = SstBlock::decode(block_bytes).unwrap();
    assert_eq!(block.block_kind(), BlockKind::RawKv);
    assert_eq!(block.to_entries(), rows);
    assert!(matches!(
        block.get_projected(b"t1/parent/0001", 1, codec.as_ref()),
        Err(SstError::InvalidEncoding(_))
    ));
}

#[test]
fn streaming_compaction_preserves_columnar_pax() {
    let codec = Arc::new(TestRowCodec::new());
    let cfg = LsmConfig {
        num_levels: 3,
        l0_compaction_trigger: 2,
        target_sst_bytes: 1024 * 1024,
        ..Default::default()
    };
    let mut engine = LsmEngine::new(cfg);
    engine.register_cf_row_codec(0, codec.clone());

    let mut store: BTreeMap<u128, Vec<u8>> = BTreeMap::new();

    // Flush L0 SST #1.
    for p in 0..10i64 {
        engine.put(
            format!("t1/parent/{p:04}").into_bytes(),
            TestRowCodec::encode_parent_value(p, Some("v1"), Some(p as f64)),
            p as u64 + 1,
        );
        engine.put(
            format!("t2/parent/{p:04}/child/00").into_bytes(),
            TestRowCodec::encode_child_value(p, 0, Some(b"c1")),
            p as u64 + 1,
        );
    }
    engine.freeze_memtable();
    let (m1, b1) = engine.build_l0_sst(101).unwrap();
    store.insert(m1.chunk_id_128(), b1);
    engine.commit_flush(m1, 20);

    // Flush L0 SST #2 (overwrites some keys + deletes one).
    engine.put(
        b"t1/parent/0003".to_vec(),
        TestRowCodec::encode_parent_value(3, Some("v2"), Some(99.5)),
        21,
    );
    engine.delete(b"t1/parent/0005".to_vec(), 22);
    engine.freeze_memtable();
    let (m2, b2) = engine.build_l0_sst(102).unwrap();
    store.insert(m2.chunk_id_128(), b2);
    engine.commit_flush(m2, 22);

    let mut written: BTreeMap<u128, Vec<u8>> = BTreeMap::new();
    let job = engine.pick_compaction().expect("should compact L0 -> L1");
    let mut next_cid = 200u128;
    let (new_metas, _obsolete, _new_manifest) = engine
        .build_compaction_cf_streaming::<_, _, _, &'static str>(
            0,
            &job,
            |cid, off, len| {
                let bytes = store.get(&cid).ok_or("missing chunk")?;
                let s = off as usize;
                Ok(bytes[s..s + len as usize].to_vec())
            },
            || {
                let c = next_cid;
                next_cid += 1;
                Ok(c)
            },
            |meta, bytes| {
                written.insert(meta.chunk_id_128(), bytes.to_vec());
                Ok(())
            },
        )
        .unwrap();

    assert_eq!(new_metas.len(), 1);
    let out_bytes = written.get(&new_metas[0].chunk_id_128()).unwrap();
    let footer = SstFooter::decode(&out_bytes[out_bytes.len() - SST_FOOTER_SIZE..]).unwrap();
    let idx = SstIndex::decode(
        &out_bytes[footer.index_off as usize..(footer.index_off as usize + footer.index_len as usize)],
    )
    .unwrap();
    assert_eq!(idx.schemas().len(), 2);

    let ie = &idx.entries()[0];
    let block_bytes = &out_bytes[ie.offset as usize..(ie.offset as usize + ie.len as usize)];
    let pax_block = SstBlock::decode(block_bytes).unwrap();
    assert_eq!(pax_block.block_kind(), BlockKind::ColumnarPax);

    // Overwritten row has updated value; deleted row is absent (bottom-level compaction).
    let (_, cols) = pax_block
        .get_projected(b"t1/parent/0003", 0b110, codec.as_ref())
        .unwrap()
        .expect("updated row");
    assert_eq!(cols[1], Some(OwnedColumnValue::Text("v2".to_owned())));
    assert_eq!(cols[2], Some(OwnedColumnValue::Float64(99.5)));
    assert_eq!(
        pax_block
            .get_projected(b"t1/parent/0005", 0b111, codec.as_ref())
            .unwrap(),
        None
    );
}

#[test]
fn rejects_sst_version_2_footer() {
    let footer = SstFooter {
        index_off: 100,
        index_len: 20,
        bloom_off: 120,
        bloom_len: 16,
        num_entries: 5,
        num_blocks: 1,
    };
    let mut fbytes = footer.encode();
    fbytes[4..6].copy_from_slice(&2u16.to_le_bytes());
    assert_eq!(
        SstFooter::decode(&fbytes),
        Err(SstError::UnsupportedVersion(2))
    );
}

#[test]
fn sst_builder_enforces_max_block_rows_256() {
    let mut builder = SstBuilder::new(DEFAULT_BLOCK_SIZE);
    for i in 0..600usize {
        builder
            .add(format!("k/{i:06}").into_bytes(), ValueEntry::Put(b"v".to_vec()))
            .unwrap();
    }
    let built = builder.finish().unwrap();
    let idx = SstIndex::decode(
        &built.bytes[built.index_off as usize..(built.index_off as usize + built.index_len as usize)],
    )
    .unwrap();
    assert!(
        idx.entries().len() >= 3,
        "expected >= 3 blocks for 600 rows, got {}",
        idx.entries().len()
    );
    let mut total = 0u32;
    for ie in idx.entries() {
        let block = SstBlock::decode(
            &built.bytes[ie.offset as usize..(ie.offset as usize + ie.len as usize)],
        )
        .unwrap();
        assert!(block.num_entries() <= MAX_BLOCK_ROWS as u32);
        total += block.num_entries();
    }
    assert_eq!(total, 600);
}

struct EvolvedSchemaCodec {
    schemas: BTreeMap<u16, TableSchema>,
}

impl EvolvedSchemaCodec {
    fn new(table_id: u16, columns: Vec<ColumnType>) -> Self {
        let mut schemas = BTreeMap::new();
        schemas.insert(table_id, TableSchema { table_id, columns });
        Self { schemas }
    }
}

impl RowCodec for EvolvedSchemaCodec {
    fn table_id_for_key(&self, key: &[u8]) -> Option<u16> {
        if key.starts_with(b"evo/") {
            Some(10)
        } else {
            None
        }
    }

    fn schema(&self, table_id: u16) -> Option<&TableSchema> {
        self.schemas.get(&table_id)
    }

    fn decode_row<'a>(
        &self,
        table_id: u16,
        value: &'a [u8],
        out: &mut Vec<Option<ColumnValue<'a>>>,
    ) -> Result<(), SstError> {
        let schema = self
            .schemas
            .get(&table_id)
            .ok_or(SstError::InvalidEncoding("unknown table_id"))?;
        if value.is_empty() {
            return Err(SstError::Truncated);
        }
        let count = value[0] as usize;
        if count != schema.columns.len() {
            return Err(SstError::InvalidEncoding("row column count mismatch"));
        }
        let mut cur = 1usize;
        for c in 0..count {
            let tag = *value.get(cur).ok_or(SstError::Truncated)?;
            cur += 1;
            match tag {
                0 => out.push(None),
                1 => {
                    let s = value.get(cur..cur + 8).ok_or(SstError::Truncated)?;
                    cur += 8;
                    let v = i64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
                    if schema.columns[c] != ColumnType::Int64 {
                        return Err(SstError::InvalidEncoding("type mismatch"));
                    }
                    out.push(Some(ColumnValue::Int64(v)));
                }
                2 => {
                    let s = value.get(cur..cur + 8).ok_or(SstError::Truncated)?;
                    cur += 8;
                    let bits = u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]);
                    if schema.columns[c] != ColumnType::Float64 {
                        return Err(SstError::InvalidEncoding("type mismatch"));
                    }
                    out.push(Some(ColumnValue::Float64(f64::from_bits(bits))));
                }
                3 => {
                    let ls = value.get(cur..cur + 4).ok_or(SstError::Truncated)?;
                    cur += 4;
                    let len = u32::from_le_bytes([ls[0], ls[1], ls[2], ls[3]]) as usize;
                    let bs = value.get(cur..cur + len).ok_or(SstError::Truncated)?;
                    cur += len;
                    let text = std::str::from_utf8(bs)
                        .map_err(|_| SstError::InvalidEncoding("invalid utf-8"))?;
                    if schema.columns[c] != ColumnType::Text {
                        return Err(SstError::InvalidEncoding("type mismatch"));
                    }
                    out.push(Some(ColumnValue::Text(text)));
                }
                4 => {
                    let ls = value.get(cur..cur + 4).ok_or(SstError::Truncated)?;
                    cur += 4;
                    let len = u32::from_le_bytes([ls[0], ls[1], ls[2], ls[3]]) as usize;
                    let bs = value.get(cur..cur + len).ok_or(SstError::Truncated)?;
                    cur += len;
                    if schema.columns[c] != ColumnType::Blob {
                        return Err(SstError::InvalidEncoding("type mismatch"));
                    }
                    out.push(Some(ColumnValue::Blob(bs)));
                }
                _ => return Err(SstError::InvalidEncoding("unknown row value tag")),
            }
        }
        if cur != value.len() {
            return Err(SstError::InvalidEncoding("trailing row bytes"));
        }
        Ok(())
    }

    fn encode_row(
        &self,
        _table_id: u16,
        cols: &[Option<ColumnValue<'_>>],
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        encode_simple_row(cols, out);
        Ok(())
    }
}

#[test]
fn pax_schema_evolution_reads_old_sst_with_index_schemas() {
    let old_codec = Arc::new(EvolvedSchemaCodec::new(
        10,
        vec![
            ColumnType::Int64,
            ColumnType::Text,
            ColumnType::Float64,
            ColumnType::Blob,
        ],
    ));
    let evolved_codec = Arc::new(EvolvedSchemaCodec::new(
        10,
        vec![
            ColumnType::Int64,
            ColumnType::Text,
            ColumnType::Float64,
            ColumnType::Blob,
            ColumnType::Int64, // Added column (ALTER TABLE ADD COLUMN)
        ],
    ));

    let mut rows = Vec::new();
    for i in 0..16i64 {
        let key = format!("evo/{i:04}").into_bytes();
        let val = if i == 5 {
            ValueEntry::Tombstone
        } else {
            let mut buf = Vec::new();
            let cols = [
                Some(ColumnValue::Int64(i)),
                if i % 3 == 0 {
                    None
                } else {
                    Some(ColumnValue::Text("row"))
                },
                Some(ColumnValue::Float64(i as f64 * 0.25)),
                Some(ColumnValue::Blob(&[0xde, 0xad, 0xbe, 0xef])),
            ];
            encode_simple_row(&cols, &mut buf);
            ValueEntry::Put(buf)
        };
        rows.push((key, val));
    }

    let mut builder = SstBuilder::with_options(DEFAULT_BLOCK_SIZE, 10, CompressionCodec::Lz4)
        .with_row_codec(Some(old_codec));
    for (k, v) in &rows {
        builder.add(k.clone(), v.clone()).unwrap();
    }
    let built = builder.finish().unwrap();

    let idx = SstIndex::decode(
        &built.bytes[built.index_off as usize..(built.index_off as usize + built.index_len as usize)],
    )
    .unwrap();
    assert_eq!(idx.schemas().len(), 1);
    assert_eq!(idx.schemas()[0].columns.len(), 4);

    let ie = &idx.entries()[0];
    let block_bytes = &built.bytes[ie.offset as usize..(ie.offset as usize + ie.len as usize)];
    let block = SstBlock::decode_with_codec_and_schemas(
        block_bytes,
        Some(evolved_codec.clone()),
        idx.schemas(),
    )
    .unwrap();
    assert_eq!(block.block_kind(), BlockKind::ColumnarPax);

    // get() returns exact 4-column rows.
    for (k, v) in &rows {
        assert_eq!(block.get(k), Some(v.clone()));
    }

    // get_projected() uses the old 4-column schema from SstIndex.
    let (tid, cols) = block
        .get_projected(b"evo/0002", 0b1001, evolved_codec.as_ref())
        .unwrap()
        .expect("live row");
    assert_eq!(tid, 10);
    assert_eq!(cols.len(), 4);
    assert_eq!(cols[0], Some(OwnedColumnValue::Int64(2)));
    assert!(cols[1].is_none());
    assert!(cols[2].is_none());
    assert_eq!(
        cols[3],
        Some(OwnedColumnValue::Blob(vec![0xde, 0xad, 0xbe, 0xef]))
    );

    // iter() lazily materializes exact 4-column rows.
    assert_eq!(block.to_entries(), rows);
}
