//! Table group and multi-CF schema catalog for `morzedb`.

use std::collections::BTreeMap;

use morzedb_turso_lsm::memcmp::{
    encode_key, encoded_key_prefix_len_with_specs, xxh3_64_be, KeyCol, KeySpec,
};
use morzedb_turso_lsm::TableBinding;
use serde::{Deserialize, Serialize};

use crate::ddl::CreateTableStmt;
use crate::SqlError;

/// Maximum monotonic `table_id` usable inside an interleaved column family.
pub const MAX_TABLE_ID: u16 = 0x7FFF;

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
    /// Return the physical column-family ID for this placement.
    pub fn cf_id(&self) -> u32 {
        match self {
            TablePlacement::Inlined { cf_id, .. } => *cf_id,
            TablePlacement::ColocatedCf { cf_id } => *cf_id,
        }
    }

    /// Build a [`TableBinding`] from this placement and `shard_prefix`,
    /// aligned with [`Catalog::encode_row_prefix`].
    ///
    /// `shard_prefix` is the encoded partition key (`[part_key_mc]`).
    ///
    /// - [`TablePlacement::Inlined`]: `key_prefix = shard_prefix` and
    ///   `table_id = self.table_id`, so [`TableBinding::full_prefix`] matches
    ///   `[part_key_mc][table_id: 2B BE]`.
    /// - [`TablePlacement::ColocatedCf`]: `key_prefix = shard_prefix` and
    ///   `table_id = 0` (does not append a spurious `0x0001`; note that
    ///   [`Catalog::encode_row_prefix`] omits any `table_id` suffix for
    ///   un-inlined `ColocatedCf` tables).
    pub fn to_binding(
        &self,
        shard_prefix: &[u8],
        has_rowid: bool,
        key_specs: Vec<KeySpec>,
    ) -> TableBinding {
        let (cf_id, table_id) = match self {
            TablePlacement::Inlined {
                cf_id, table_id, ..
            } => (*cf_id, *table_id),
            TablePlacement::ColocatedCf { cf_id } => (*cf_id, 0),
        };
        TableBinding {
            cf_id,
            key_prefix: shard_prefix.to_vec(),
            table_id,
            is_index: false,
            has_rowid,
            key_specs,
        }
    }
}

/// Metadata for a local secondary index attached to a table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LocalIndexMeta {
    pub name: String,
    pub cols: Vec<String>,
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
    pub normalized_ddl: String,
    pub placement: TablePlacement,
    #[serde(default)]
    pub local_indexes: Vec<LocalIndexMeta>,
}

impl TableMeta {
    /// Build a [`TableBinding`] wiring this table directly onto its physical CF,
    /// matching [`Catalog::encode_row_prefix`].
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
        self.placement
            .to_binding(shard_prefix, has_rowid, key_specs)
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
    pub next_table_id: u16,
    pub schema_version: u64,
}

/// In-memory catalog tracking table groups, column families, interleaved
/// hierarchies, and partition key encoding rules.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Catalog {
    groups: BTreeMap<String, TableGroupMeta>,
    table_to_group: BTreeMap<String, String>,
    next_group_id: u32,
    next_cf_id: u32,
}

impl Catalog {
    pub fn new() -> Self {
        Self {
            groups: BTreeMap::new(),
            table_to_group: BTreeMap::new(),
            next_group_id: 1,
            next_cf_id: 0,
        }
    }

    /// Create a new table group with the given sharding strategy.
    pub fn create_table_group(
        &mut self,
        name: &str,
        strategy: ShardStrategy,
    ) -> Result<&TableGroupMeta, SqlError> {
        let key = norm(name);
        if key.is_empty() {
            return Err(SqlError::Catalog("table group name must not be empty".to_string()));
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
            next_table_id: 0x0002,
            schema_version: 1,
        };
        self.groups.insert(key.clone(), meta);
        Ok(self.groups.get(&key).expect("just inserted"))
    }

    /// Register a table from a parsed [`CreateTableStmt`], enforcing
    /// interleave, table-group, and CF allocation rules.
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

        let col_types: BTreeMap<String, String> = stmt
            .columns
            .iter()
            .map(|(n, ty)| (norm(n), normalize_sql_type(ty)))
            .collect();

        // Resolve target group.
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
            // Standalone table: create a dedicated implicit single-table group
            // without silently attaching to an existing user group of the same name.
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
            gk
        };

        // If caller explicitly specified SHARD BY on a table inside a group,
        // verify it matches the group strategy.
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

            // Validate partition column prefix count and types.
            validate_interleave_prefix(
                &stmt.name,
                &stmt.partition_cols,
                &col_types,
                parent,
            )?;

            if group.next_table_id > MAX_TABLE_ID {
                return Err(SqlError::Catalog(format!(
                    "table group '{group_key}' exhausted interleaved table_id space"
                )));
            }
            let cf_id = parent.cf_id;
            let table_id = group.next_table_id;
            group.next_table_id += 1;
            group.schema_version += 1;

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
                normalized_ddl: stmt.normalized_sqlite_ddl.clone(),
                placement: TablePlacement::Inlined {
                    cf_id,
                    parent_table: parent_key,
                    table_id,
                },
                local_indexes: Vec::new(),
            }
        } else {
            // Un-inlined table: allocate a fresh cf_id so its SSTs, Blooms, and
            // compactions never mix with other tables in the same group.
            let cf_id = self.next_cf_id;
            self.next_cf_id = self
                .next_cf_id
                .checked_add(1)
                .ok_or_else(|| SqlError::Catalog("column family id overflow".to_string()))?;
            let group = self
                .groups
                .get_mut(&group_key)
                .ok_or_else(|| SqlError::Catalog(format!("unknown table group '{group_key}'")))?;
            group.next_cf_id = self.next_cf_id;
            group.schema_version += 1;

            TableMeta {
                name: table_key.clone(),
                cf_id,
                table_id: 0x0001,
                parent: None,
                partition_cols: stmt.partition_cols.iter().map(|c| norm(c)).collect(),
                clustering_cols: stmt
                    .clustering_cols
                    .iter()
                    .map(|(c, desc)| (norm(c), *desc))
                    .collect(),
                col_types,
                normalized_ddl: stmt.normalized_sqlite_ddl.clone(),
                placement: TablePlacement::ColocatedCf { cf_id },
                local_indexes: Vec::new(),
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

    /// Remove a table from its group. Fails if any child table is still
    /// interleaved inside it.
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
        self.table_to_group.remove(&tk);
        Ok(removed)
    }

    /// Register a local secondary index on an existing table.
    pub fn add_local_index(
        &mut self,
        group: &str,
        table: &str,
        index_name: &str,
        cols: Vec<String>,
    ) -> Result<(), SqlError> {
        let gk = norm(group);
        let tk = norm(table);
        let idx_name = norm(index_name);
        let norm_cols: Vec<String> = cols.into_iter().map(|c| norm(&c)).collect();
        if norm_cols.is_empty() {
            return Err(SqlError::Catalog(format!(
                "local index '{index_name}' on table '{table}' must have at least one column"
            )));
        }
        let grp = self
            .groups
            .get_mut(&gk)
            .ok_or_else(|| SqlError::Catalog(format!("unknown table group '{group}'")))?;
        let meta = grp.tables.get_mut(&tk).ok_or_else(|| {
            SqlError::Catalog(format!("unknown table '{table}' in group '{group}'"))
        })?;
        meta.local_indexes.push(LocalIndexMeta {
            name: idx_name,
            cols: norm_cols,
        });
        grp.schema_version += 1;
        Ok(())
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

    /// Find `(group_name, &TableMeta)` by table name alone.
    pub fn find_table(&self, table: &str) -> Option<(&str, &TableMeta)> {
        let tk = norm(table);
        let gk = self.table_to_group.get(&tk)?;
        let meta = self.groups.get(gk)?.tables.get(&tk)?;
        Some((gk.as_str(), meta))
    }

    /// Returns `true` if `cf_id` inside `group` hosts an interleaved table
    /// hierarchy (more than one table shares `cf_id` or a table is `Inlined`).
    pub fn is_cf_inlined(&self, group: &str, cf_id: u32) -> bool {
        let Some(grp) = self.groups.get(&norm(group)) else {
            return false;
        };
        let mut count = 0usize;
        for t in grp.tables.values() {
            if t.cf_id == cf_id {
                if matches!(t.placement, TablePlacement::Inlined { .. }) {
                    return true;
                }
                count += 1;
                if count > 1 {
                    return true;
                }
            }
        }
        false
    }

    /// Return all distinct `cf_id`s registered across all table groups.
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

    /// Encode the partition key for `group`. Prepends `xxh3_64_be` for
    /// [`ShardStrategy::Hash`], and omits the hash prefix for `Range` and `None`.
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

    /// Encode the physical row prefix for `(group, table, part_cols)`.
    ///
    /// - Inlined CF: `[part_key_mc][table_id: 2B BE]`
    /// - Un-inlined CF: `[part_key_mc]`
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

fn types_compatible(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    let is_int = |t: &str| matches!(t, "INT" | "INTEGER" | "BIGINT" | "SMALLINT" | "TINYINT");
    if is_int(a) && is_int(b) {
        return true;
    }
    let is_text = |t: &str| t == "TEXT" || t.starts_with("VARCHAR") || t.starts_with("CHAR");
    if is_text(a) && is_text(b) {
        return true;
    }
    false
}

/// Count how many memcmp-encoded columns appear in `key` using `specs` for
/// per-column direction (defaulting to `KeySpec::asc()` beyond `specs.len()`).
fn count_encoded_key_cols_with_specs(key: &[u8], specs: &[KeySpec]) -> Result<usize, SqlError> {
    let mut pos = 0usize;
    let mut cols = 0usize;
    while pos < key.len() {
        let spec = specs.get(cols).copied().unwrap_or_default();
        let len = encoded_key_prefix_len_with_specs(&key[pos..], 1, &[spec])
            .map_err(|e| SqlError::Key(format!("invalid split key encoding: {e}")))?;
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
/// Composite `RANGE` split keys within a logical partition (for example,
/// `(bucket_id, obj_key)`) are allowed **unless** a table in the group defines
/// a local secondary index whose leading columns do not include the split-key
/// prefix. Split keys containing more columns than a table's primary key are
/// rejected.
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

    let inlined_table_ids: Vec<u16> = tables
        .iter()
        .filter_map(|t| match t.placement {
            TablePlacement::Inlined { table_id, .. } => Some(table_id),
            TablePlacement::ColocatedCf { .. } => None,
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

        // Parse partition columns first (always ascending).
        let mut pos = 0usize;
        let mut part_cols_parsed = 0usize;
        while pos < body.len() && part_cols_parsed < table.partition_cols.len() {
            let len = encoded_key_prefix_len_with_specs(&body[pos..], 1, &[KeySpec::asc()])
                .map_err(|e| SqlError::Key(format!("invalid split key encoding: {e}")))?;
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
            // For groups with interleaved tables, account for a 2-byte
            // big-endian `table_id` between `partition_cols` and
            // `clustering_cols` and skip non-matching tables so `ColocatedCf`
            // and sibling `Inlined` tables do not fail decoding it as a column.
            if body.len() >= pos + 2 {
                let candidate_tid = u16::from_be_bytes([body[pos], body[pos + 1]]);
                if inlined_table_ids.contains(&candidate_tid) {
                    if !matches!(
                        table.placement,
                        TablePlacement::Inlined { table_id, .. } if table_id == candidate_tid
                    ) {
                        continue;
                    }
                    pos += 2;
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

        // Sub-partition split: split key extends past partition columns into
        // clustering columns. Every local secondary index must include the
        // full split-key column prefix so index entries remain shard-local.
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
