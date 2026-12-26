use morzedb_proto::{SqlRow, SqlValue};

use crate::error::MorzeDbError;

/// Returns a static label for a `SqlValue` variant.
pub fn sql_value_type_name(val: &SqlValue) -> &'static str {
    match val {
        SqlValue::Null => "NULL",
        SqlValue::Int(_) => "INT",
        SqlValue::Real(_) => "REAL",
        SqlValue::Text(_) => "TEXT",
        SqlValue::Blob(_) => "BLOB",
    }
}

/// Converts a Rust value into a `SqlValue` query parameter.
pub trait ToSql {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError>;
}

impl ToSql for SqlValue {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(self.clone())
    }
}

impl ToSql for &SqlValue {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok((*self).clone())
    }
}

impl ToSql for i64 {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Int(*self))
    }
}

impl ToSql for i32 {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Int(i64::from(*self)))
    }
}

impl ToSql for i16 {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Int(i64::from(*self)))
    }
}

impl ToSql for u32 {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Int(i64::from(*self)))
    }
}

impl ToSql for u64 {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        let v = i64::try_from(*self).map_err(|_| {
            MorzeDbError::InvalidArgument(format!("u64 parameter {self} overflows i64"))
        })?;
        Ok(SqlValue::Int(v))
    }
}

impl ToSql for f64 {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Real(*self))
    }
}

impl ToSql for bool {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Int(if *self { 1 } else { 0 }))
    }
}

impl ToSql for &str {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Text((*self).to_string()))
    }
}

impl ToSql for String {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Text(self.clone()))
    }
}

impl ToSql for &String {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Text((*self).clone()))
    }
}

impl ToSql for &[u8] {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Blob((*self).to_vec()))
    }
}

impl ToSql for Vec<u8> {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Blob(self.clone()))
    }
}

impl ToSql for &Vec<u8> {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Blob((*self).clone()))
    }
}

impl ToSql for [u8; 16] {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Blob(self.to_vec()))
    }
}

impl ToSql for &[u8; 16] {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Blob(self.to_vec()))
    }
}

impl<T: ToSql> ToSql for Option<T> {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        match self {
            Some(v) => v.to_sql(),
            None => Ok(SqlValue::Null),
        }
    }
}

impl<T: ToSql> ToSql for &Option<T> {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        match self {
            Some(v) => v.to_sql(),
            None => Ok(SqlValue::Null),
        }
    }
}

/// Converts a `SqlValue` column value into a Rust value.
pub trait FromSql: Sized {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError>;
}

impl FromSql for SqlValue {
    fn from_sql(_column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        Ok(value.clone())
    }
}

impl FromSql for i64 {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Int(v) => Ok(*v),
            other => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "INT",
                got: sql_value_type_name(other),
            }),
        }
    }
}

impl FromSql for i32 {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Int(v) => i32::try_from(*v).map_err(|_| {
                MorzeDbError::InvalidArgument(format!(
                    "column '{column}' value {v} out of range for i32"
                ))
            }),
            other => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "INT",
                got: sql_value_type_name(other),
            }),
        }
    }
}

impl FromSql for i16 {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Int(v) => i16::try_from(*v).map_err(|_| {
                MorzeDbError::InvalidArgument(format!(
                    "column '{column}' value {v} out of range for i16"
                ))
            }),
            other => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "INT",
                got: sql_value_type_name(other),
            }),
        }
    }
}

impl FromSql for u32 {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Int(v) => u32::try_from(*v).map_err(|_| {
                MorzeDbError::InvalidArgument(format!(
                    "column '{column}' value {v} out of range for u32"
                ))
            }),
            other => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "INT",
                got: sql_value_type_name(other),
            }),
        }
    }
}

impl FromSql for u64 {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Int(v) if *v >= 0 => Ok(*v as u64),
            SqlValue::Int(_) => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "non-negative INT",
                got: "negative INT",
            }),
            other => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "INT",
                got: sql_value_type_name(other),
            }),
        }
    }
}

impl FromSql for f64 {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Real(v) => Ok(*v),
            other => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "REAL",
                got: sql_value_type_name(other),
            }),
        }
    }
}

impl FromSql for bool {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Int(0) => Ok(false),
            SqlValue::Int(1) => Ok(true),
            SqlValue::Int(other) => Err(MorzeDbError::InvalidArgument(format!(
                "column '{column}' value {other} is not a valid bool (expected 0 or 1)"
            ))),
            other => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "INT",
                got: sql_value_type_name(other),
            }),
        }
    }
}

impl FromSql for String {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Text(s) => Ok(s.clone()),
            other => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "TEXT",
                got: sql_value_type_name(other),
            }),
        }
    }
}

impl FromSql for Vec<u8> {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Blob(b) => Ok(b.clone()),
            other => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "BLOB",
                got: sql_value_type_name(other),
            }),
        }
    }
}

impl FromSql for [u8; 16] {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Blob(b) => <[u8; 16]>::try_from(b.as_slice()).map_err(|_| {
                MorzeDbError::InvalidArgument(format!(
                    "column '{column}' expected 16-byte BLOB, got {} bytes",
                    b.len()
                ))
            }),
            other => Err(MorzeDbError::TypeMismatch {
                column: column.to_string(),
                expected: "BLOB",
                got: sql_value_type_name(other),
            }),
        }
    }
}

impl<T: FromSql> FromSql for Option<T> {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Null => Ok(None),
            other => T::from_sql(column, other).map(Some),
        }
    }
}

/// A typed SQL result row paired with its column names.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    columns: Vec<String>,
    values: Vec<SqlValue>,
}

impl Row {
    pub fn new(columns: Vec<String>, values: Vec<SqlValue>) -> Self {
        Self { columns, values }
    }

    pub fn from_sql_row(columns: Vec<String>, row: SqlRow) -> Self {
        Self {
            columns,
            values: row.values,
        }
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    pub fn values(&self) -> &[SqlValue] {
        &self.values
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Reads and converts column at `idx`.
    pub fn get<T: FromSql>(&self, idx: usize) -> Result<T, MorzeDbError> {
        let value = self.values.get(idx).ok_or_else(|| {
            MorzeDbError::InvalidArgument(format!(
                "column index {idx} out of bounds (row has {} columns)",
                self.values.len()
            ))
        })?;
        let col_name = self.columns.get(idx).map(String::as_str).unwrap_or("?");
        T::from_sql(col_name, value)
    }

    /// Reads and converts the first column matching `name`.
    pub fn get_by_name<T: FromSql>(&self, name: &str) -> Result<T, MorzeDbError> {
        let idx = self
            .columns
            .iter()
            .position(|c| c == name)
            .ok_or_else(|| MorzeDbError::InvalidArgument(format!("unknown column '{name}'")))?;
        self.get(idx)
    }
}

/// Converts a `Row` into a strongly typed domain struct.
pub trait FromRow: Sized {
    fn from_row(row: &Row) -> Result<Self, MorzeDbError>;
}

impl FromRow for Row {
    fn from_row(row: &Row) -> Result<Self, MorzeDbError> {
        Ok(row.clone())
    }
}

/// Builds a `Vec<SqlValue>` from heterogeneous parameters implementing `ToSql`.
///
/// Panics if any parameter fails `ToSql::to_sql` (for example `u64` values
/// greater than `i64::MAX`). Use [`try_params!`] for fallible conversion.
///
/// ```
/// use morzedb_client::params;
/// let p = params![42_i64, "hello", true];
/// assert_eq!(p.len(), 3);
/// ```
#[macro_export]
macro_rules! params {
    () => {
        Vec::<$crate::SqlValue>::new()
    };
    ($($val:expr),+ $(,)?) => {{
        let mut __params = Vec::<$crate::SqlValue>::new();
        $(
            __params.push(
                $crate::ToSql::to_sql(&$val)
                    .expect("failed to convert parameter to SqlValue")
            );
        )+
        __params
    }};
}

/// Builds a `Result<Vec<SqlValue>, MorzeDbError>` from heterogeneous parameters
/// implementing `ToSql`, returning an error instead of panicking on failure.
///
/// ```
/// use morzedb_client::try_params;
/// let p = try_params![42_i64, "hello", true].unwrap();
/// assert_eq!(p.len(), 3);
/// ```
#[macro_export]
macro_rules! try_params {
    () => {
        Ok::<Vec<$crate::SqlValue>, $crate::MorzeDbError>(Vec::new())
    };
    ($($val:expr),+ $(,)?) => {{
        (|| -> Result<Vec<$crate::SqlValue>, $crate::MorzeDbError> {
            let mut __params = Vec::<$crate::SqlValue>::new();
            $(
                __params.push($crate::ToSql::to_sql(&$val)?);
            )+
            Ok(__params)
        })()
    }};
}
