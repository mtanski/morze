//! `RowCodec` implementation bridging SQLite/Turso `ImmutableRecord` binary rows
//! to `morze-lsm` `BlockKind::ColumnarPax` SSTable data blocks.

use std::collections::BTreeMap;

use morze_lsm::column_codec::{
    ColumnType as PaxColumnType, ColumnValue, RowCodec, TableSchema,
};
use morze_lsm::SstError;
use turso_core::types::ImmutableRecord;
use turso_core::Value;

use crate::engine::{ColumnType, KeyLayout, TableBinding};
use crate::memcmp::{encoded_key_prefix_len_with_specs, KeySpec};

/// Convert a `turso-lsm` [`ColumnType`] to a `morze-lsm` PAX [`PaxColumnType`].
#[inline]
pub fn to_pax_column_type(ty: ColumnType) -> PaxColumnType {
    match ty {
        ColumnType::Int => PaxColumnType::Int64,
        ColumnType::Real => PaxColumnType::Float64,
        ColumnType::Text => PaxColumnType::Text,
        ColumnType::Blob => PaxColumnType::Blob,
    }
}

/// Read a SQLite big-endian varint (1..=9 bytes) from `buf`, returning
/// `(value, bytes_consumed)`.
#[inline]
fn read_sqlite_varint(buf: &[u8]) -> Result<(u64, usize), SstError> {
    if buf.is_empty() {
        return Err(SstError::Truncated);
    }
    let mut val = 0u64;
    for (idx, &byte) in buf.iter().take(8).enumerate() {
        val = (val << 7) | u64::from(byte & 0x7F);
        if (byte & 0x80) == 0 {
            return Ok((val, idx + 1));
        }
    }
    let Some(&ninth) = buf.get(8) else {
        return Err(SstError::Truncated);
    };
    val = (val << 8) | u64::from(ninth);
    Ok((val, 9))
}

#[inline]
fn decode_signed_be(bytes: &[u8]) -> i64 {
    let mut acc = if bytes.first().is_some_and(|b| (*b & 0x80) != 0) {
        !0u64
    } else {
        0u64
    };
    for &b in bytes {
        acc = (acc << 8) | u64::from(b);
    }
    acc as i64
}

/// [`RowCodec`] that decodes and re-encodes SQLite/Turso binary record payloads
/// for all registered non-index tables in a single column family.
///
/// Keys belonging to secondary/auto indexes, typeless tables, or unknown table
/// IDs return `None` from [`RowCodec::table_id_for_key`], causing `SstBuilder`
/// to fall back to `BlockKind::RawKv` without altering index entries.
#[derive(Debug, Clone)]
pub struct SqliteRecordCodec {
    key_prefix: Vec<u8>,
    key_layout: KeyLayout,
    parent_key_specs: Vec<KeySpec>,
    schemas: BTreeMap<u16, TableSchema>,
}

impl SqliteRecordCodec {
    /// Build a [`SqliteRecordCodec`] for `cf_id` from table bindings.
    ///
    /// Returns `None` if `cf_id` has no non-index tables with declared
    /// `col_types`, or if eligible tables disagree on `key_prefix`,
    /// `key_layout`, or interleaved `parent_key_specs`.
    pub fn from_bindings<'a>(
        cf_id: u32,
        bindings: impl IntoIterator<Item = &'a TableBinding>,
    ) -> Option<Self> {
        let mut key_prefix: Option<Vec<u8>> = None;
        let mut key_layout: Option<KeyLayout> = None;
        let mut parent_key_specs: Vec<KeySpec> = Vec::new();
        let mut schemas: BTreeMap<u16, TableSchema> = BTreeMap::new();

        for binding in bindings {
            if binding.cf_id != cf_id || binding.is_index || binding.col_types.is_empty() {
                continue;
            }
            match &key_prefix {
                None => key_prefix = Some(binding.key_prefix.clone()),
                Some(existing) if existing.as_slice() == binding.key_prefix.as_slice() => {}
                Some(_) => return None,
            }
            match key_layout {
                None => {
                    key_layout = Some(binding.key_layout);
                    if let KeyLayout::Interleaved { parent_pk_cols } = binding.key_layout {
                        parent_key_specs = binding
                            .key_specs
                            .iter()
                            .take(parent_pk_cols)
                            .copied()
                            .collect();
                    }
                }
                Some(existing) if existing == binding.key_layout => {
                    if let KeyLayout::Interleaved { parent_pk_cols } = existing {
                        let specs_match = binding
                            .key_specs
                            .iter()
                            .take(parent_pk_cols)
                            .copied()
                            .eq(parent_key_specs.iter().copied());
                        if !specs_match {
                            return None;
                        }
                    }
                }
                Some(_) => return None,
            }

            let columns: Vec<PaxColumnType> = binding
                .col_types
                .iter()
                .copied()
                .map(to_pax_column_type)
                .collect();
            schemas.insert(
                binding.table_id,
                TableSchema {
                    table_id: binding.table_id,
                    columns,
                },
            );
        }

        if schemas.is_empty() {
            return None;
        }
        Some(Self {
            key_prefix: key_prefix.unwrap_or_default(),
            key_layout: key_layout.unwrap_or(KeyLayout::Prefixed),
            parent_key_specs,
            schemas,
        })
    }

    /// Return the registered table schemas keyed by `table_id`.
    pub fn schemas(&self) -> &BTreeMap<u16, TableSchema> {
        &self.schemas
    }

    /// Return the physical [`KeyLayout`] used to locate `table_id` in keys.
    pub fn key_layout(&self) -> KeyLayout {
        self.key_layout
    }

    /// Return the shared `key_prefix` preceding keys in this CF.
    pub fn key_prefix(&self) -> &[u8] {
        &self.key_prefix
    }

    fn extract_raw_table_id(&self, key: &[u8]) -> Option<u16> {
        if !key.starts_with(&self.key_prefix) {
            return None;
        }
        let rest = &key[self.key_prefix.len()..];
        match self.key_layout {
            KeyLayout::Prefixed => {
                if rest.len() < 2 {
                    return None;
                }
                Some(u16::from_be_bytes([rest[0], rest[1]]))
            }
            KeyLayout::Interleaved { parent_pk_cols } => {
                let parent_len = encoded_key_prefix_len_with_specs(
                    rest,
                    parent_pk_cols,
                    &self.parent_key_specs,
                )
                .ok()?;
                let tid_end = parent_len.checked_add(2)?;
                if rest.len() < tid_end {
                    return None;
                }
                Some(u16::from_be_bytes([rest[parent_len], rest[parent_len + 1]]))
            }
        }
    }
}

impl RowCodec for SqliteRecordCodec {
    fn table_id_for_key(&self, key: &[u8]) -> Option<u16> {
        let tid = self.extract_raw_table_id(key)?;
        self.schemas.contains_key(&tid).then_some(tid)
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
            .ok_or(SstError::InvalidEncoding("unknown table_id in row codec"))?;
        out.clear();

        let (hdr_size_u64, mut hdr_off) = read_sqlite_varint(value)?;
        let hdr_size = usize::try_from(hdr_size_u64)
            .map_err(|_| SstError::InvalidEncoding("sqlite record header size overflow"))?;
        if hdr_size < hdr_off || hdr_size > value.len() {
            return Err(SstError::Truncated);
        }

        let mut body_off = hdr_size;
        let mut col_idx = 0usize;
        while hdr_off < hdr_size {
            if col_idx >= schema.columns.len() {
                return Err(SstError::InvalidEncoding(
                    "sqlite record has more columns than schema",
                ));
            }
            let (st, consumed) = read_sqlite_varint(&value[hdr_off..hdr_size])?;
            hdr_off = hdr_off
                .checked_add(consumed)
                .ok_or(SstError::InvalidEncoding("sqlite record header overflow"))?;

            let expected = schema.columns[col_idx];
            let cell = match st {
                0 => None,
                1 => {
                    let end = body_off.checked_add(1).ok_or(SstError::Truncated)?;
                    let slice = value.get(body_off..end).ok_or(SstError::Truncated)?;
                    body_off = end;
                    int_cell_for_type(decode_signed_be(slice), expected)?
                }
                2 => {
                    let end = body_off.checked_add(2).ok_or(SstError::Truncated)?;
                    let slice = value.get(body_off..end).ok_or(SstError::Truncated)?;
                    body_off = end;
                    int_cell_for_type(decode_signed_be(slice), expected)?
                }
                3 => {
                    let end = body_off.checked_add(3).ok_or(SstError::Truncated)?;
                    let slice = value.get(body_off..end).ok_or(SstError::Truncated)?;
                    body_off = end;
                    int_cell_for_type(decode_signed_be(slice), expected)?
                }
                4 => {
                    let end = body_off.checked_add(4).ok_or(SstError::Truncated)?;
                    let slice = value.get(body_off..end).ok_or(SstError::Truncated)?;
                    body_off = end;
                    int_cell_for_type(decode_signed_be(slice), expected)?
                }
                5 => {
                    let end = body_off.checked_add(6).ok_or(SstError::Truncated)?;
                    let slice = value.get(body_off..end).ok_or(SstError::Truncated)?;
                    body_off = end;
                    int_cell_for_type(decode_signed_be(slice), expected)?
                }
                6 => {
                    let end = body_off.checked_add(8).ok_or(SstError::Truncated)?;
                    let slice = value.get(body_off..end).ok_or(SstError::Truncated)?;
                    body_off = end;
                    int_cell_for_type(decode_signed_be(slice), expected)?
                }
                7 => {
                    if expected != PaxColumnType::Float64 {
                        return Err(SstError::InvalidEncoding(
                            "sqlite float value does not match schema column type",
                        ));
                    }
                    let end = body_off.checked_add(8).ok_or(SstError::Truncated)?;
                    let slice = value.get(body_off..end).ok_or(SstError::Truncated)?;
                    body_off = end;
                    let bits = u64::from_be_bytes([
                        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6],
                        slice[7],
                    ]);
                    Some(ColumnValue::Float64(f64::from_bits(bits)))
                }
                8 => int_cell_for_type(0, expected)?,
                9 => int_cell_for_type(1, expected)?,
                10 | 11 => {
                    return Err(SstError::InvalidEncoding(
                        "reserved sqlite serial type in record",
                    ));
                }
                n if n >= 12 && (n & 1) == 0 => {
                    if expected != PaxColumnType::Blob {
                        return Err(SstError::InvalidEncoding(
                            "sqlite blob value does not match schema column type",
                        ));
                    }
                    let len = usize::try_from((n - 12) / 2)
                        .map_err(|_| SstError::InvalidEncoding("blob length overflow"))?;
                    let end = body_off.checked_add(len).ok_or(SstError::Truncated)?;
                    let slice = value.get(body_off..end).ok_or(SstError::Truncated)?;
                    body_off = end;
                    Some(ColumnValue::Blob(slice))
                }
                n => {
                    if expected != PaxColumnType::Text {
                        return Err(SstError::InvalidEncoding(
                            "sqlite text value does not match schema column type",
                        ));
                    }
                    let len = usize::try_from((n - 13) / 2)
                        .map_err(|_| SstError::InvalidEncoding("text length overflow"))?;
                    let end = body_off.checked_add(len).ok_or(SstError::Truncated)?;
                    let slice = value.get(body_off..end).ok_or(SstError::Truncated)?;
                    body_off = end;
                    let text = std::str::from_utf8(slice)
                        .map_err(|_| SstError::InvalidEncoding("invalid utf-8 in sqlite text"))?;
                    Some(ColumnValue::Text(text))
                }
            };
            out.push(cell);
            col_idx += 1;
        }

        if col_idx != schema.columns.len() {
            return Err(SstError::InvalidEncoding(
                "sqlite record has fewer columns than schema",
            ));
        }
        if body_off != value.len() {
            return Err(SstError::InvalidEncoding(
                "sqlite record has trailing bytes after body",
            ));
        }
        Ok(())
    }

    fn encode_row(
        &self,
        table_id: u16,
        cols: &[Option<ColumnValue<'_>>],
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        let schema = self
            .schemas
            .get(&table_id)
            .ok_or(SstError::InvalidEncoding("unknown table_id in row codec"))?;
        self.encode_row_with_schema(schema, cols, out)
    }

    fn encode_row_with_schema(
        &self,
        schema: &TableSchema,
        cols: &[Option<ColumnValue<'_>>],
        out: &mut Vec<u8>,
    ) -> Result<(), SstError> {
        if cols.len() != schema.columns.len() {
            return Err(SstError::InvalidEncoding(
                "column slice length does not match schema",
            ));
        }

        let mut vals = Vec::with_capacity(cols.len());
        for (idx, col) in cols.iter().enumerate() {
            let expected = schema.columns[idx];
            let v = match col {
                None => Value::Null,
                Some(ColumnValue::Int64(n)) if expected == PaxColumnType::Int64 => {
                    Value::from_i64(*n)
                }
                Some(ColumnValue::Float64(f)) if expected == PaxColumnType::Float64 => {
                    Value::from_f64(*f)
                }
                Some(ColumnValue::Text(s)) if expected == PaxColumnType::Text => {
                    Value::Text((*s).into())
                }
                Some(ColumnValue::Blob(b)) if expected == PaxColumnType::Blob => {
                    Value::Blob(b.to_vec())
                }
                Some(_) => {
                    return Err(SstError::InvalidEncoding(
                        "column value type does not match schema",
                    ));
                }
            };
            vals.push(v);
        }

        let rec = ImmutableRecord::from_values(&vals, vals.len())
            .map_err(|_| SstError::InvalidEncoding("failed to encode sqlite record"))?;
        out.extend_from_slice(rec.as_blob());
        Ok(())
    }
}

#[inline]
fn int_cell_for_type<'a>(val: i64, expected: PaxColumnType) -> Result<Option<ColumnValue<'a>>, SstError> {
    match expected {
        PaxColumnType::Int64 => Ok(Some(ColumnValue::Int64(val))),
        PaxColumnType::Float64 => {
            let as_f64 = val as f64;
            if as_f64 as i64 == val {
                Ok(Some(ColumnValue::Float64(as_f64)))
            } else {
                Err(SstError::InvalidEncoding(
                    "integer in REAL column exceeds exact f64 precision",
                ))
            }
        }
        _ => Err(SstError::InvalidEncoding(
            "sqlite integer value does not match schema column type",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use morze_lsm::sstable::{BlockKind, SstBlock, SstBuilder, ValueEntry};
    use turso_core::Numeric;

    use super::*;
    use crate::memcmp::{encode_col_into, KeyCol};

    fn make_interleaved_bindings() -> Vec<TableBinding> {
        vec![
            TableBinding {
                cf_id: 1,
                key_prefix: Vec::new(),
                table_id: 0,
                is_index: false,
                has_rowid: false,
                key_specs: vec![KeySpec::asc()],
                col_types: vec![
                    ColumnType::Int,
                    ColumnType::Real,
                    ColumnType::Text,
                    ColumnType::Blob,
                ],
                key_layout: KeyLayout::Interleaved { parent_pk_cols: 1 },
            },
            TableBinding {
                cf_id: 1,
                key_prefix: Vec::new(),
                table_id: 1,
                is_index: false,
                has_rowid: false,
                key_specs: vec![KeySpec::asc(), KeySpec::asc()],
                col_types: vec![ColumnType::Int, ColumnType::Int, ColumnType::Blob],
                key_layout: KeyLayout::Interleaved { parent_pk_cols: 1 },
            },
            // Secondary index in the same CF must be ignored by table_id_for_key.
            TableBinding {
                cf_id: 1,
                key_prefix: Vec::new(),
                table_id: 2,
                is_index: true,
                has_rowid: false,
                key_specs: Vec::new(),
                col_types: Vec::new(),
                key_layout: KeyLayout::Prefixed,
            },
        ]
    }

    fn parent_key(pid: i64) -> Vec<u8> {
        let mut k = Vec::new();
        encode_col_into(&mut k, &KeyCol::Int(pid), KeySpec::asc());
        k.extend_from_slice(&0u16.to_be_bytes());
        k
    }

    fn child_key(pid: i64, cid: i64) -> Vec<u8> {
        let mut k = Vec::new();
        encode_col_into(&mut k, &KeyCol::Int(pid), KeySpec::asc());
        k.extend_from_slice(&1u16.to_be_bytes());
        encode_col_into(&mut k, &KeyCol::Int(cid), KeySpec::asc());
        k
    }

    fn encode_sqlite(vals: &[Value]) -> Vec<u8> {
        ImmutableRecord::from_values(vals, vals.len())
            .expect("encode sqlite record")
            .as_blob()
            .to_vec()
    }

    #[test]
    fn round_trips_interleaved_sqlite_records_in_columnar_pax_block() {
        let bindings = make_interleaved_bindings();
        let codec = Arc::new(
            SqliteRecordCodec::from_bindings(1, bindings.iter()).expect("build codec"),
        );

        let rows = vec![
            (
                parent_key(1),
                encode_sqlite(&[
                    Value::from_i64(1),
                    Value::from_f64(3.25),
                    Value::Text("alpha".into()),
                    Value::Blob(vec![0x01, 0x02]),
                ]),
            ),
            (
                child_key(1, 0),
                encode_sqlite(&[
                    Value::from_i64(1),
                    Value::from_i64(0),
                    Value::Blob(vec![0xAA, 0xBB, 0xCC]),
                ]),
            ),
            (
                parent_key(2),
                encode_sqlite(&[
                    Value::from_i64(2),
                    Value::from_i64(42), // INT in REAL column
                    Value::Null,
                    Value::Null,
                ]),
            ),
            (
                child_key(2, 1),
                encode_sqlite(&[Value::from_i64(2), Value::from_i64(1), Value::Null]),
            ),
        ];

        // Index keys must return None so SstBuilder falls back to RawKv.
        let mut idx_key = Vec::new();
        idx_key.extend_from_slice(&2u16.to_be_bytes());
        encode_col_into(&mut idx_key, &KeyCol::Int(9), KeySpec::asc());
        assert_eq!(codec.table_id_for_key(&idx_key), None);

        let mut builder = SstBuilder::new(4096).with_row_codec(Some(codec.clone()));
        for (k, v) in &rows {
            builder
                .add(k.clone(), ValueEntry::Put(v.clone()))
                .expect("add row");
        }
        let built = builder.finish().expect("finish sst");
        let idx = morze_lsm::sstable::SstIndex::decode(
            &built.bytes[built.index_off as usize..(built.index_off as usize + built.index_len as usize)],
        )
        .expect("decode index");
        let ie = &idx.entries()[0];
        let block_bytes = &built.bytes[ie.offset as usize..(ie.offset as usize + ie.len as usize)];

        let decoded = SstBlock::decode_with_codec(block_bytes, codec.clone())
            .expect("decode ColumnarPax block");
        assert_eq!(decoded.block_kind(), BlockKind::ColumnarPax);
        let entries = decoded.to_entries();
        assert_eq!(entries.len(), rows.len());

        // Check parent row 0 round-trips identically.
        assert_eq!(entries[0].0, rows[0].0);
        let ValueEntry::Put(ref v0) = entries[0].1 else {
            panic!("expected Put for row 0");
        };
        let rec0 = ImmutableRecord::from_bin_record(v0.clone());
        let vals0 = rec0.get_values().expect("vals 0");
        assert_eq!(vals0[0], turso_core::ValueRef::Numeric(Numeric::Integer(1)));
        match vals0[1] {
            turso_core::ValueRef::Numeric(Numeric::Float(f)) => {
                assert_eq!(f64::from(f).to_bits(), 3.25f64.to_bits());
            }
            other => panic!("expected Float(3.25), got {other:?}"),
        }
        match vals0[2] {
            turso_core::ValueRef::Text(t) => assert_eq!(t.as_str(), "alpha"),
            other => panic!("expected Text(alpha), got {other:?}"),
        }
        assert_eq!(vals0[3], turso_core::ValueRef::Blob(&[0x01, 0x02]));

        // Check parent row 2: INT-in-REAL becomes float 42.0, NULLs preserved.
        let ValueEntry::Put(ref v2) = entries[2].1 else {
            panic!("expected Put for row 2");
        };
        let rec2 = ImmutableRecord::from_bin_record(v2.clone());
        let vals2 = rec2.get_values().expect("vals 2");
        assert_eq!(vals2[0], turso_core::ValueRef::Numeric(Numeric::Integer(2)));
        match vals2[1] {
            turso_core::ValueRef::Numeric(Numeric::Float(f)) => {
                assert_eq!(f64::from(f).to_bits(), 42.0f64.to_bits());
            }
            other => panic!("expected Float(42.0), got {other:?}"),
        }
        assert_eq!(vals2[2], turso_core::ValueRef::Null);
        assert_eq!(vals2[3], turso_core::ValueRef::Null);

        // Check child row 3: NULL blob preserved.
        let ValueEntry::Put(ref v3) = entries[3].1 else {
            panic!("expected Put for row 3");
        };
        let rec3 = ImmutableRecord::from_bin_record(v3.clone());
        let vals3 = rec3.get_values().expect("vals 3");
        assert_eq!(vals3[0], turso_core::ValueRef::Numeric(Numeric::Integer(2)));
        assert_eq!(vals3[1], turso_core::ValueRef::Numeric(Numeric::Integer(1)));
        assert_eq!(vals3[2], turso_core::ValueRef::Null);

        // Verify schema evolution: a 5-column SqliteRecordCodec reads the old
        // 4-column parent rows cleanly using `idx.schemas()`.
        let mut evolved_bindings = make_interleaved_bindings();
        evolved_bindings[0].col_types.push(ColumnType::Text);
        let evolved_codec = Arc::new(
            SqliteRecordCodec::from_bindings(1, evolved_bindings.iter())
                .expect("build evolved codec"),
        );
        let evolved_block = SstBlock::decode_with_codec_and_schemas(
            block_bytes,
            Some(evolved_codec),
            idx.schemas(),
        )
        .expect("decode old ColumnarPax block with evolved codec");
        let evolved_entries = evolved_block.to_entries();
        assert_eq!(evolved_entries.len(), rows.len());
        let ValueEntry::Put(ref ev0) = evolved_entries[0].1 else {
            panic!("expected Put for evolved row 0");
        };
        let erec0 = ImmutableRecord::from_bin_record(ev0.clone());
        let evals0 = erec0.get_values().expect("evolved vals 0");
        assert_eq!(evals0.len(), 4);
        assert_eq!(evals0[0], turso_core::ValueRef::Numeric(Numeric::Integer(1)));
    }
}
