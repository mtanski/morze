//! Table group and multi-CF schema catalog for `morzedb`.

use std::collections::{BTreeMap, BTreeSet};

use morzedb_turso_lsm::memcmp::{
    encode_key, encoded_key_prefix_len_with_specs, is_valid_column_lead_byte, xxh3_64_be, KeyCol,
    KeySpec,
};
use morzedb_turso_lsm::{ColumnType, KeyLayout, TableBinding};
use serde::{Deserialize, Serialize};

use crate::ddl::CreateTableStmt;
use crate::SqlError;

/// First monotonic `table_id` assigned to interleaved tables.
///
/// Its high byte (`0x04`) lies strictly outside all valid ASC (`0x00..=0x03`)
/// and DESC (`0xFC..=0xFF`) memcomparable column lead bytes so a 2-byte
/// big-endian `table_id` can never be confused with encoded column data.
pub const MIN_INLINED_TABLE_ID: u16 = 0x0400;

/// Maximum monotonic object ID usable inside an interleaved column family.
///
/// Every ID in `MIN_INLINED_TABLE_ID..=MAX_TABLE_ID` has its high byte in
/// `0x04..=0xFB`, strictly outside all valid ASC (`0x00..=0x03`) and DESC
/// (`0xFC..=0xFF`) memcomparable column lead bytes.
pub const MAX_TABLE_ID: u16 = 0xFBFF;

/// Partitioning strategy shared by every table in a table group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardStrategy {
    Hash,
    Range,
    None,
}

/// Physical placement of a table inside a column family.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum TablePlacement {
    /// Physically interleaved inside a parent table's column family.
    Inlined {
        cf_id: u32,
        parent_table: String,
        table_id: u16,
    },
    /// Isolated in its own column family inside the table group's shared
    /// partition key space.
    ColocatedCf { cf_id: u32 },
}

impl TablePlacement {
    pub fn cf_id(&self) -> u32 {
        match self {
            TablePlacement::Inlined { cf_id, .. } => *cf_id,
            TablePlacement::ColocatedCf { cf_id } => *cf_id,
        }
    }

    pub fn to_binding(
        &self,
        shard_prefix: &[u8],
        has_rowid: bool,
        key_specs: Vec<KeySpec>,
        inlined: bool,
        col_types: Vec<ColumnType>,
        key_layout: KeyLayout,
    ) -> TableBinding {
        let (cf_id, table_id) = match self {
            TablePlacement::Inlined {
                cf_id, table_id, ..
            } => (*cf_id, *table_id),
            TablePlacement::ColocatedCf { cf_id } => {
                (*cf_id, if inlined { MIN_INLINED_TABLE_ID } else { 0 })
            }
        };
        TableBinding {
            cf_id,
            key_prefix: shard_prefix.to_vec(),
            table_id,
            is_index: false,
            has_rowid,
            key_specs,
            col_types,
            key_layout,
        }
    }
}

/// Metadata for a local secondary index attached to a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalIndexMeta {
    pub name: String,
    pub cols: Vec<String>,
    #[serde(default)]
    pub index_id: u16,
    #[serde(default)]
    pub ddl_sql: String,
}

/// Metadata for a single SQL table registered in a table group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableMeta {
    pub name: String,
    pub cf_id: u32,
    pub table_id: u16,
    pub parent: Option<String>,
    pub partition_cols: Vec<String>,
    pub clustering_cols: Vec<(String, bool)>,
    pub col_types: BTreeMap<String, String>,
    /// Strict column storage classes in table declaration order.
    #[serde(default)]
    pub strict_col_types: Vec<ColumnType>,
    pub normalized_ddl: String,
    pub placement: TablePlacement,
    /// Sticky flag indicating whether this table's CF uses a 2-byte `table_id`
    /// tag in the interleaved key layout. Once latched `true` by attaching an
    /// interleaved child table, it never flips back to `false` even if all
    /// children are later dropped.
    #[serde(default)]
    pub inlined: bool,
    /// Number of leading primary key columns belonging to the root parent
    /// table for interleaved children (used to locate the 2-byte `table_id`).
    #[serde(default)]
    pub parent_pk_cols: Option<usize>,
    #[serde(default)]
    pub local_indexes: Vec<LocalIndexMeta>,
    /// Persisted CF-scoped IDs assigned to SQLite-managed auto-indexes
    /// (e.g. `UNIQUE` / `PRIMARY KEY` backing indexes) on this table.
    #[serde(default)]
    pub auto_indexes: BTreeMap<String, u16>,
}

impl TableMeta {
    pub fn to_binding(&self, shard_prefix: &[u8], has_rowid: bool) -> TableBinding {
        let key_specs = self
            .partition_cols
            .iter()
            .map(|_| KeySpec::asc())
            .chain(self.clustering_cols.iter().map(|(_, desc)| {
                if *desc {
                    KeySpec::desc()
                } else {
                    KeySpec::asc()
                }
            }))
            .collect();
        let key_layout = if self.inlined || matches!(self.placement, TablePlacement::Inlined { .. })
        {
            let pk_cols = self
                .parent_pk_cols
                .unwrap_or_else(|| self.partition_cols.len() + self.clustering_cols.len());
            KeyLayout::Interleaved {
                parent_pk_cols: pk_cols,
            }
        } else {
            KeyLayout::Prefixed
        };
        self.placement.to_binding(
            shard_prefix,
            has_rowid,
            key_specs,
            self.inlined,
            self.strict_col_types.clone(),
            key_layout,
        )
    }
}

/// Metadata for a table group sharing one partition key space and shard strategy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableGroupMeta {
    pub group_id: u32,
    pub name: String,
    pub strategy: ShardStrategy,
    pub tables: BTreeMap<String, TableMeta>,
    pub next_cf_id: u32,
    /// Per-CF monotonic object ID allocator shared across interleaved tables,
    /// explicit secondary indexes, and SQLite auto-indexes within each CF.
    #[serde(default)]
    pub cf_next_object_id: BTreeMap<u32, u16>,
    pub schema_version: u64,
    #[serde(default)]
    pub auto_created: bool,
}

/// In-memory catalog tracking table groups, column families, interleaved
/// hierarchies, and partition key encoding rules.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Catalog {
    groups: BTreeMap<String, TableGroupMeta>,
    table_to_group: BTreeMap<String, String>,
    next_group_id: u32,
    next_cf_id: u32,
    #[serde(default)]
    pub last_applied_ddl_seq: u64,
}

impl Catalog {
    pub fn new() -> Self {
        Self {
            groups: BTreeMap::new(),
            table_to_group: BTreeMap::new(),
            next_group_id: 1,
            next_cf_id: 1,
            last_applied_ddl_seq: 0,
        }
    }

    pub fn create_table_group(
        &mut self,
        name: &str,
        strategy: ShardStrategy,
    ) -> Result<&TableGroupMeta, SqlError> {
        let key = norm(name);
        if key.is_empty() {
            return Err(SqlError::Catalog(
                "table group name must not be empty".to_string(),
            ));
        }
        if self.groups.contains_key(&key) {
            return Err(SqlError::Catalog(format!(
                "table group '{name}' already exists"
            )));
        }
        let group_id = self.next_group_id;
        self.next_group_id = self
            .next_group_id
            .checked_add(1)
            .ok_or_else(|| SqlError::Catalog("table group id overflow".to_string()))?;
        let meta = TableGroupMeta {
            group_id,
            name: key.clone(),
            strategy,
            tables: BTreeMap::new(),
            next_cf_id: self.next_cf_id,
            cf_next_object_id: BTreeMap::new(),
            schema_version: 1,
            auto_created: false,
        };
        self.groups.insert(key.clone(), meta);
        Ok(self.groups.get(&key).expect("just inserted"))
    }

    pub fn create_table(&mut self, stmt: &CreateTableStmt) -> Result<TableMeta, SqlError> {
        let table_key = norm(&stmt.name);
        if table_key.is_empty() {
            return Err(SqlError::Catalog("table name must not be empty".to_string()));
        }
        if self.table_to_group.contains_key(&table_key) {
            if stmt.if_not_exists {
                let gname = self.table_to_group[&table_key].clone();
                return self
                    .get_table(&gname, &table_key)
                    .cloned()
                    .ok_or_else(|| SqlError::Catalog(format!("missing table '{table_key}'")));
            }
            return Err(SqlError::Catalog(format!(
                "table '{}' already exists",
                stmt.name
            )));
        }

        let mut col_types: BTreeMap<String, String> = BTreeMap::new();
        let mut strict_col_types: Vec<ColumnType> = Vec::with_capacity(stmt.columns.len());
        for (n, ty) in &stmt.columns {
            let strict_ty = parse_strict_column_type(ty).map_err(|e| {
                SqlError::Catalog(format!("table '{}' column '{n}': {e}", stmt.name))
            })?;
            col_types.insert(norm(n), normalize_sql_type(ty));
            strict_col_types.push(strict_ty);
        }

        // Check CF id overflow before mutating groups/next_group_id for standalone tables.
        let new_cf_id = if stmt.interleave_parent.is_none() {
            let cf_id = self.next_cf_id;
            let next_cf = self
                .next_cf_id
                .checked_add(1)
                .ok_or_else(|| SqlError::Catalog("column family id overflow".to_string()))?;
            Some((cf_id, next_cf))
        } else {
            None
        };

        let group_key = if let Some(ref g) = stmt.table_group {
            let gk = norm(g);
            if !self.groups.contains_key(&gk) {
                return Err(SqlError::Catalog(format!("unknown table group '{g}'")));
            }
            gk
        } else if let Some(ref parent) = stmt.interleave_parent {
            let pk = norm(parent);
            self.table_to_group.get(&pk).cloned().ok_or_else(|| {
                SqlError::Catalog(format!("interleave parent table '{parent}' does not exist"))
            })?
        } else {
            let mut gk = table_key.clone();
            if self.groups.contains_key(&gk) {
                let mut suffix = 1u64;
                loop {
                    let candidate = format!("__standalone_{table_key}_{suffix}");
                    if !self.groups.contains_key(&candidate) {
                        gk = candidate;
                        break;
                    }
                    suffix += 1;
                }
            }
            let strategy = stmt.shard_strategy.unwrap_or(ShardStrategy::None);
            self.create_table_group(&gk, strategy)?;
            if let Some(grp) = self.groups.get_mut(&gk) {
                grp.auto_created = true;
            }
            gk
        };

        if let Some(requested) = stmt.shard_strategy {
            let group_strategy = self.groups[&group_key].strategy;
            if requested != group_strategy {
                return Err(SqlError::Catalog(format!(
                    "table '{}' shard strategy {:?} does not match group '{}' strategy {:?}",
                    stmt.name, requested, group_key, group_strategy
                )));
            }
        }

        let meta = if let Some(ref parent_name) = stmt.interleave_parent {
            let parent_key = norm(parent_name);
            let group = self
                .groups
                .get_mut(&group_key)
                .ok_or_else(|| SqlError::Catalog(format!("unknown table group '{group_key}'")))?;
            let parent = group.tables.get(&parent_key).ok_or_else(|| {
                SqlError::Catalog(format!(
                    "interleave parent '{parent_name}' does not exist in table group '{group_key}'"
                ))
            })?;

            validate_interleave_prefix(&stmt.name, &stmt.partition_cols, &col_types, parent)?;

            let cf_id = parent.cf_id;
            let parent_pk_cols = parent
                .parent_pk_cols
                .unwrap_or_else(|| parent.partition_cols.len() + parent.clustering_cols.len());
            let table_id = alloc_cf_object_id_in_group(group, cf_id)?;
            group.schema_version += 1;
            // Latch `inlined = true` permanently on the parent and root CF table.
            for tbl in group.tables.values_mut() {
                if tbl.cf_id == cf_id {
                    tbl.inlined = true;
                }
            }

            TableMeta {
                name: table_key.clone(),
                cf_id,
                table_id,
                parent: Some(parent_key.clone()),
                partition_cols: stmt.partition_cols.iter().map(|c| norm(c)).collect(),
                clustering_cols: stmt
                    .clustering_cols
                    .iter()
                    .map(|(c, desc)| (norm(c), *desc))
                    .collect(),
                col_types,
                strict_col_types,
                normalized_ddl: stmt.normalized_sqlite_ddl.clone(),
                placement: TablePlacement::Inlined {
                    cf_id,
                    parent_table: parent_key,
                    table_id,
                },
                inlined: true,
                parent_pk_cols: Some(parent_pk_cols),
                local_indexes: Vec::new(),
                auto_indexes: BTreeMap::new(),
            }
        } else {
            let (cf_id, next_cf_id) = new_cf_id.expect("checked for non-interleaved table");
            self.next_cf_id = next_cf_id;
            let group = self
                .groups
                .get_mut(&group_key)
                .ok_or_else(|| SqlError::Catalog(format!("unknown table group '{group_key}'")))?;
            group.next_cf_id = self.next_cf_id;
            group
                .cf_next_object_id
                .entry(cf_id)
                .or_insert(MIN_INLINED_TABLE_ID + 1);
            group.schema_version += 1;

            TableMeta {
                name: table_key.clone(),
                cf_id,
                table_id: MIN_INLINED_TABLE_ID,
                parent: None,
                partition_cols: stmt.partition_cols.iter().map(|c| norm(c)).collect(),
                clustering_cols: stmt
                    .clustering_cols
                    .iter()
                    .map(|(c, desc)| (norm(c), *desc))
                    .collect(),
                col_types,
                strict_col_types,
                normalized_ddl: stmt.normalized_sqlite_ddl.clone(),
                placement: TablePlacement::ColocatedCf { cf_id },
                inlined: false,
                parent_pk_cols: None,
                local_indexes: Vec::new(),
                auto_indexes: BTreeMap::new(),
            }
        };

        self.groups
            .get_mut(&group_key)
            .expect("group exists")
            .tables
            .insert(table_key.clone(), meta.clone());
        self.table_to_group.insert(table_key, group_key);
        Ok(meta)
    }

    pub fn drop_table(&mut self, group: &str, table: &str) -> Result<TableMeta, SqlError> {
        let gk = norm(group);
        let tk = norm(table);
        let grp = self
            .groups
            .get_mut(&gk)
            .ok_or_else(|| SqlError::Catalog(format!("unknown table group '{group}'")))?;
        if !grp.tables.contains_key(&tk) {
            return Err(SqlError::Catalog(format!(
                "unknown table '{table}' in group '{group}'"
            )));
        }
        if let Some(child) = grp
            .tables
            .values()
            .find(|t| t.parent.as_deref() == Some(tk.as_str()))
        {
            return Err(SqlError::Catalog(format!(
                "cannot drop table '{table}': child table '{}' is interleaved in it",
                child.name
            )));
        }
        let removed = grp.tables.remove(&tk).expect("checked contains_key");
        grp.schema_version += 1;
        let remove_group = grp.auto_created && grp.tables.is_empty();
        self.table_to_group.remove(&tk);
        if remove_group {
            self.groups.remove(&gk);
        }
        Ok(removed)
    }

    pub fn add_local_index(
        &mut self,
        group: &str,
        table: &str,
        index_name: &str,
        cols: Vec<String>,
    ) -> Result<(), SqlError> {
        let norm_cols: Vec<String> = cols.into_iter().map(|c| norm(&c)).collect();
        if norm_cols.is_empty() {
            return Err(SqlError::Catalog(format!(
                "local index '{index_name}' on table '{table}' must have at least one column"
            )));
        }
        self.add_local_index_ddl(group, table, index_name, norm_cols, String::new())
            .map(|_| ())
    }

    pub fn add_local_index_ddl(
        &mut self,
        group: &str,
        table: &str,
        index_name: &str,
        cols: Vec<String>,
        ddl_sql: String,
    ) -> Result<u16, SqlError> {
        let gk = norm(group);
        let tk = norm(table);
        let idx_name = norm(index_name);
        let norm_cols: Vec<String> = cols.into_iter().map(|c| norm(&c)).collect();
        let grp = self
            .groups
            .get_mut(&gk)
            .ok_or_else(|| SqlError::Catalog(format!("unknown table group '{group}'")))?;
        let cf_id = {
            let meta = grp.tables.get(&tk).ok_or_else(|| {
                SqlError::Catalog(format!("unknown table '{table}' in group '{group}'"))
            })?;
            if meta.local_indexes.iter().any(|i| i.name == idx_name) {
                return Err(SqlError::Catalog(format!(
                    "local index '{index_name}' already exists on table '{table}'"
                )));
            }
            meta.cf_id
        };
        let index_id = alloc_cf_object_id_in_group(grp, cf_id)?;
        let meta = grp.tables.get_mut(&tk).expect("checked above");
        meta.local_indexes.push(LocalIndexMeta {
            name: idx_name,
            cols: norm_cols,
            index_id,
            ddl_sql,
        });
        grp.schema_version += 1;
        Ok(index_id)
    }

    /// Peek the next object ID that will be allocated in `cf_id` inside `group`.
    pub fn peek_next_cf_object_id(&self, group: &str, cf_id: u32) -> Result<u16, SqlError> {
        let gk = norm(group);
        let grp = self
            .groups
            .get(&gk)
            .ok_or_else(|| SqlError::Catalog(format!("unknown table group '{group}'")))?;
        let next = grp
            .cf_next_object_id
            .get(&cf_id)
            .copied()
            .unwrap_or(MIN_INLINED_TABLE_ID + 1);
        if next > MAX_TABLE_ID {
            return Err(SqlError::Catalog(format!(
                "column family {cf_id} in group '{gk}' exhausted object ID space"
            )));
        }
        Ok(next)
    }

    /// Return the persisted CF-scoped ID for SQLite auto-index `index_name` on
    /// `table`, allocating a fresh monotonic ID from the CF's namespace if absent.
    pub fn get_or_alloc_auto_index_id(
        &mut self,
        group: &str,
        table: &str,
        index_name: &str,
    ) -> Result<u16, SqlError> {
        let gk = norm(group);
        let tk = norm(table);
        let idx_name = norm(index_name);
        let grp = self
            .groups
            .get_mut(&gk)
            .ok_or_else(|| SqlError::Catalog(format!("unknown table group '{group}'")))?;
        let cf_id = {
            let meta = grp.tables.get(&tk).ok_or_else(|| {
                SqlError::Catalog(format!("unknown table '{table}' in group '{group}'"))
            })?;
            if let Some(&existing) = meta.auto_indexes.get(&idx_name) {
                return Ok(existing);
            }
            meta.cf_id
        };
        let id = alloc_cf_object_id_in_group(grp, cf_id)?;
        let meta = grp.tables.get_mut(&tk).expect("checked above");
        meta.auto_indexes.insert(idx_name, id);
        grp.schema_version += 1;
        Ok(id)
    }

    pub fn drop_local_index(&mut self, index_name: &str) -> bool {
        let idx_name = norm(index_name);
        for grp in self.groups.values_mut() {
            for meta in grp.tables.values_mut() {
                if let Some(pos) = meta.local_indexes.iter().position(|i| i.name == idx_name) {
                    meta.local_indexes.remove(pos);
                    grp.schema_version += 1;
                    return true;
                }
            }
        }
        false
    }

    pub fn get_group(&self, name: &str) -> Option<&TableGroupMeta> {
        self.groups.get(&norm(name))
    }

    pub fn groups(&self) -> impl Iterator<Item = &TableGroupMeta> {
        self.groups.values()
    }

    pub fn get_table(&self, group: &str, table: &str) -> Option<&TableMeta> {
        self.groups.get(&norm(group))?.tables.get(&norm(table))
    }

    pub fn find_table(&self, table: &str) -> Option<(&str, &TableMeta)> {
        let tk = norm(table);
        let gk = self.table_to_group.get(&tk)?;
        let meta = self.groups.get(gk)?.tables.get(&tk)?;
        Some((gk.as_str(), meta))
    }

    pub fn is_cf_inlined(&self, group: &str, cf_id: u32) -> bool {
        let Some(grp) = self.groups.get(&norm(group)) else {
            return false;
        };
        grp.tables
            .values()
            .any(|t| t.cf_id == cf_id && (t.inlined || matches!(t.placement, TablePlacement::Inlined { .. })))
    }

    pub fn all_cf_ids(&self) -> Vec<u32> {
        let mut ids: Vec<u32> = self
            .groups
            .values()
            .flat_map(|g| g.tables.values().map(|t| t.cf_id))
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    pub fn compute_partition_key(
        &self,
        group: &str,
        cols: &[KeyCol<'_>],
    ) -> Result<Vec<u8>, SqlError> {
        let grp = self
            .get_group(group)
            .ok_or_else(|| SqlError::Catalog(format!("unknown table group '{group}'")))?;
        let encoded = encode_key(cols, &[]);
        match grp.strategy {
            ShardStrategy::Hash => {
                let hash = xxh3_64_be(&encoded);
                let mut out = Vec::with_capacity(8 + encoded.len());
                out.extend_from_slice(&hash);
                out.extend_from_slice(&encoded);
                Ok(out)
            }
            ShardStrategy::Range | ShardStrategy::None => Ok(encoded),
        }
    }

    pub fn encode_row_prefix(
        &self,
        group: &str,
        table: &str,
        part_cols: &[KeyCol<'_>],
    ) -> Result<Vec<u8>, SqlError> {
        let meta = self.get_table(group, table).ok_or_else(|| {
            SqlError::Catalog(format!("unknown table '{table}' in group '{group}'"))
        })?;
        let mut out = self.compute_partition_key(group, part_cols)?;
        if self.is_cf_inlined(group, meta.cf_id) {
            out.extend_from_slice(&meta.table_id.to_be_bytes());
        }
        Ok(out)
    }
}

fn validate_interleave_prefix(
    child_name: &str,
    child_part_cols: &[String],
    child_col_types: &BTreeMap<String, String>,
    parent: &TableMeta,
) -> Result<(), SqlError> {
    if parent.partition_cols.is_empty() {
        return Err(SqlError::Catalog(format!(
            "cannot interleave '{child_name}' in parent '{}': parent has no partition key columns",
            parent.name
        )));
    }
    if child_part_cols.len() < parent.partition_cols.len() {
        return Err(SqlError::Catalog(format!(
            "cannot interleave '{child_name}' in parent '{}': expected at least {} partition columns, got {}",
            parent.name,
            parent.partition_cols.len(),
            child_part_cols.len()
        )));
    }
    for (i, parent_col) in parent.partition_cols.iter().enumerate() {
        let child_col = norm(&child_part_cols[i]);
        let p_ty = parent
            .col_types
            .get(parent_col)
            .map(|s| s.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                SqlError::Catalog(format!(
                    "cannot interleave '{child_name}' in parent '{}': parent partition column '{parent_col}' is missing a declared type",
                    parent.name
                ))
            })?;
        let c_ty = child_col_types
            .get(&child_col)
            .map(|s| s.as_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                SqlError::Catalog(format!(
                    "cannot interleave '{child_name}' in parent '{}': child partition column '{child_col}' is missing a declared type",
                    parent.name
                ))
            })?;
        if !types_compatible(p_ty, c_ty) {
            return Err(SqlError::Catalog(format!(
                "cannot interleave '{child_name}' in parent '{}': partition column {i} type mismatch ('{c_ty}' vs '{p_ty}')",
                parent.name
            )));
        }
    }
    Ok(())
}

fn alloc_cf_object_id_in_group(group: &mut TableGroupMeta, cf_id: u32) -> Result<u16, SqlError> {
    let entry = group
        .cf_next_object_id
        .entry(cf_id)
        .or_insert(MIN_INLINED_TABLE_ID + 1);
    let id = *entry;
    if id < MIN_INLINED_TABLE_ID || id > MAX_TABLE_ID {
        return Err(SqlError::Catalog(format!(
            "table group '{}' column family {cf_id} exhausted object ID space",
            group.name
        )));
    }
    *entry = id.checked_add(1).ok_or_else(|| {
        SqlError::Catalog(format!(
            "table group '{}' column family {cf_id} object ID overflow",
            group.name
        ))
    })?;
    Ok(id)
}

fn norm(name: &str) -> String {
    name.trim()
        .trim_matches(|c| c == '"' || c == '`' || c == '[' || c == ']')
        .to_ascii_lowercase()
}

fn normalize_sql_type(ty: &str) -> String {
    ty.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase()
}

/// Parse a declared SQL column type into its strict storage class.
///
/// Fails closed on empty, `ANY`, or unrecognized types.
pub fn parse_strict_column_type(ty: &str) -> Result<ColumnType, SqlError> {
    let norm_ty = normalize_sql_type(ty);
    if norm_ty.is_empty() {
        return Err(SqlError::Catalog(
            "column type must not be empty under strict typing".to_string(),
        ));
    }
    let is_bounded = |base: &str| {
        norm_ty == base
            || norm_ty.strip_prefix(base).is_some_and(|rest| {
                let r = rest.trim();
                r.starts_with('(') && r.ends_with(')')
            })
    };
    match norm_ty.as_str() {
        "INT" | "INTEGER" | "BIGINT" | "MEDIUMINT" | "SMALLINT" | "TINYINT" | "INT2" | "INT8"
        | "BOOLEAN" | "BOOL" | "TIMESTAMP" | "DATETIME" | "DATE" => Ok(ColumnType::Int),
        "REAL" | "DOUBLE" | "DOUBLE PRECISION" | "FLOAT" => Ok(ColumnType::Real),
        "TEXT" | "CLOB" | "STRING" => Ok(ColumnType::Text),
        "BLOB" | "BYTES" => Ok(ColumnType::Blob),
        _ if is_bounded("VARCHAR")
            || is_bounded("CHAR")
            || is_bounded("CHARACTER")
            || is_bounded("NCHAR")
            || is_bounded("NVARCHAR") =>
        {
            Ok(ColumnType::Text)
        }
        _ if is_bounded("VARBINARY") || is_bounded("BINARY") => Ok(ColumnType::Blob),
        _ => Err(SqlError::Catalog(format!(
            "unsupported column type '{norm_ty}' under strict typing"
        ))),
    }
}

fn types_compatible(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    let is_int = |t: &str| {
        matches!(
            t,
            "INT" | "INTEGER" | "BIGINT" | "MEDIUMINT" | "SMALLINT" | "TINYINT" | "INT2" | "INT8"
        )
    };
    if is_int(a) && is_int(b) {
        return true;
    }
    let is_bounded_type = |t: &str, base: &str| {
        t.strip_prefix(base)
            .is_some_and(|rest| rest.is_empty() || rest.trim_start().starts_with('('))
    };
    let is_text =
        |t: &str| t == "TEXT" || is_bounded_type(t, "VARCHAR") || is_bounded_type(t, "CHAR");
    if is_text(a) && is_text(b) {
        return true;
    }
    false
}

fn count_encoded_key_cols_with_specs(key: &[u8], specs: &[KeySpec]) -> Result<usize, SqlError> {
    let mut pos = 0usize;
    let mut cols = 0usize;
    while pos < key.len() {
        let spec = specs.get(cols).copied().unwrap_or_default();
        let len = encoded_key_prefix_len_with_specs(&key[pos..], 1, &[spec])?;
        if len == 0 {
            return Err(SqlError::Key(
                "split key decoding made zero progress".to_string(),
            ));
        }
        pos += len;
        cols += 1;
    }
    Ok(cols)
}

/// Validate a shard `split_key` against a table group's sharding strategy and
/// table local secondary indexes.
///
/// Only interprets the 2 bytes immediately following `partition_cols` as an
/// interleaved `table_id` when its leading byte is outside all valid
/// memcomparable column lead bytes (`0x00..=0x03`, `0xFC..=0xFF`) and the
/// resulting `u16` matches an `Inlined` table in `tables`.
pub fn validate_split_key_for_group(
    group: &TableGroupMeta,
    tables: &[TableMeta],
    split_key: &[u8],
) -> Result<(), SqlError> {
    if split_key.is_empty() {
        return Err(SqlError::Catalog(format!(
            "cannot split table group '{}': split key must not be empty",
            group.name
        )));
    }

    let body = match group.strategy {
        ShardStrategy::None => {
            return Err(SqlError::Catalog(format!(
                "cannot split table group '{}' with SHARD BY NONE",
                group.name
            )));
        }
        ShardStrategy::Hash => {
            if split_key.len() < 8 {
                return Err(SqlError::Catalog(format!(
                    "cannot split hash table group '{}': split key must be at least 8 bytes (got {})",
                    group.name,
                    split_key.len()
                )));
            }
            if split_key.len() == 8 {
                return Ok(());
            }
            &split_key[8..]
        }
        ShardStrategy::Range => split_key,
    };

    if tables.is_empty() {
        let _ = count_encoded_key_cols_with_specs(body, &[])?;
        return Ok(());
    }

    let inlined_cf_ids: BTreeSet<u32> = group
        .tables
        .values()
        .chain(tables.iter())
        .filter(|t| t.inlined || matches!(t.placement, TablePlacement::Inlined { .. }))
        .map(|t| t.cf_id)
        .collect();
    let inlined_table_ids: Vec<u16> = tables
        .iter()
        .filter_map(|t| match t.placement {
            TablePlacement::Inlined { table_id, .. } if table_id >= MIN_INLINED_TABLE_ID => {
                Some(table_id)
            }
            TablePlacement::ColocatedCf { cf_id }
                if inlined_cf_ids.contains(&cf_id) && t.table_id >= MIN_INLINED_TABLE_ID =>
            {
                Some(t.table_id)
            }
            _ => None,
        })
        .collect();

    for table in tables {
        let all_pk_cols: Vec<String> = table
            .partition_cols
            .iter()
            .cloned()
            .chain(table.clustering_cols.iter().map(|(c, _)| c.clone()))
            .collect();
        let clust_specs: Vec<KeySpec> = table
            .clustering_cols
            .iter()
            .map(|(_, desc)| {
                if *desc {
                    KeySpec::desc()
                } else {
                    KeySpec::asc()
                }
            })
            .collect();

        let mut pos = 0usize;
        let mut part_cols_parsed = 0usize;
        while pos < body.len() && part_cols_parsed < table.partition_cols.len() {
            let len = encoded_key_prefix_len_with_specs(&body[pos..], 1, &[KeySpec::asc()])?;
            if len == 0 {
                return Err(SqlError::Key(
                    "split key decoding made zero progress".to_string(),
                ));
            }
            pos += len;
            part_cols_parsed += 1;
        }

        let num_split_cols = if pos == body.len() {
            part_cols_parsed
        } else {
            // Only bytes outside valid memcmp column lead tags can introduce an
            // unambiguous 2-byte big-endian `table_id`.
            let lead = body[pos];
            if !is_valid_column_lead_byte(lead) {
                if body.len() < pos + 2 {
                    return Err(SqlError::Key(
                        "truncated interleaved table_id in split key".to_string(),
                    ));
                }
                let candidate_tid = u16::from_be_bytes([body[pos], body[pos + 1]]);
                let table_tid = match table.placement {
                    TablePlacement::Inlined { table_id, .. } => Some(table_id),
                    TablePlacement::ColocatedCf { cf_id } if inlined_cf_ids.contains(&cf_id) => {
                        Some(table.table_id)
                    }
                    _ => None,
                };
                if inlined_table_ids.contains(&candidate_tid) {
                    if table_tid != Some(candidate_tid) {
                        continue;
                    }
                    pos += 2;
                } else {
                    return Err(SqlError::Catalog(format!(
                        "cannot split table group '{}': unknown interleaved table_id 0x{candidate_tid:04x}",
                        group.name
                    )));
                }
            }
            if pos == body.len() {
                part_cols_parsed
            } else {
                let clust_cols_parsed =
                    count_encoded_key_cols_with_specs(&body[pos..], &clust_specs)?;
                part_cols_parsed + clust_cols_parsed
            }
        };

        if num_split_cols > all_pk_cols.len() {
            return Err(SqlError::Catalog(format!(
                "cannot split table group '{}': split key has {num_split_cols} columns, exceeding table '{}' primary key length ({})",
                group.name,
                table.name,
                all_pk_cols.len()
            )));
        }

        if num_split_cols <= table.partition_cols.len() {
            continue;
        }

        let required_prefix = &all_pk_cols[..num_split_cols];
        for idx in &table.local_indexes {
            let matches_prefix = idx.cols.len() >= required_prefix.len()
                && idx
                    .cols
                    .iter()
                    .zip(required_prefix.iter())
                    .all(|(a, b)| a.eq_ignore_ascii_case(b));
            if !matches_prefix {
                return Err(SqlError::Catalog(format!(
                    "cannot perform sub-partition split on table group '{}': table '{}' has local secondary index '{}' ({:?}) that does not include the split-key prefix ({:?})",
                    group.name, table.name, idx.name, idx.cols, required_prefix
                )));
            }
        }
    }

    Ok(())
}
