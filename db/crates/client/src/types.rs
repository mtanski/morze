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

impl ToSql for i8 {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Int(i64::from(*self)))
    }
}

impl ToSql for u8 {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Int(i64::from(*self)))
    }
}

impl ToSql for u16 {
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

impl ToSql for f32 {
    fn to_sql(&self) -> Result<SqlValue, MorzeDbError> {
        Ok(SqlValue::Real(f64::from(*self)))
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

impl FromSql for i8 {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Int(v) => i8::try_from(*v).map_err(|_| {
                MorzeDbError::InvalidArgument(format!(
                    "column '{column}' value {v} out of range for i8"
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

impl FromSql for u8 {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Int(v) => u8::try_from(*v).map_err(|_| {
                MorzeDbError::InvalidArgument(format!(
                    "column '{column}' value {v} out of range for u8"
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

impl FromSql for u16 {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Int(v) => u16::try_from(*v).map_err(|_| {
                MorzeDbError::InvalidArgument(format!(
                    "column '{column}' value {v} out of range for u16"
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

impl FromSql for f32 {
    fn from_sql(column: &str, value: &SqlValue) -> Result<Self, MorzeDbError> {
        match value {
            SqlValue::Real(v) => {
                let f = *v as f32;
                if v.is_finite() && !f.is_finite() {
                    return Err(MorzeDbError::InvalidArgument(format!(
                        "column '{column}' value {v} out of range for f32"
                    )));
                }
                Ok(f)
            }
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

// Memcomparable ascending key encoding tags matching `morzedb-turso-lsm::memcmp`.
const TAG_NULL: u8 = 0x00;
const TAG_NUM: u8 = 0x01;
const TAG_TEXT: u8 = 0x02;
const TAG_BLOB: u8 = 0x03;

const NUM_NEG_INF: u8 = 0x00;
const NUM_NEG_FINITE: u8 = 0x01;
const NUM_ZERO: u8 = 0x02;
const NUM_POS_FINITE: u8 = 0x03;
const NUM_POS_INF: u8 = 0x04;

const EXP_BIAS: i32 = 2048;

#[inline]
fn decompose_i64(v: i64) -> (bool, i32, u64) {
    debug_assert!(v != 0);
    let is_neg = v < 0;
    let mag = v.unsigned_abs();
    let lz = mag.leading_zeros();
    let mant = mag << lz;
    let exp = 63 - lz as i32;
    (is_neg, exp, mant)
}

#[inline]
fn decompose_f64(v: f64) -> (bool, i32, u64) {
    debug_assert!(v.is_finite() && v != 0.0);
    let is_neg = v.is_sign_negative();
    let bits = v.abs().to_bits();
    let raw_exp = ((bits >> 52) & 0x7FF) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    if raw_exp == 0 {
        let lz = frac.leading_zeros();
        let mant = frac << lz;
        let exp = -1074 + (63 - lz as i32);
        (is_neg, exp, mant)
    } else {
        let sig = (1u64 << 52) | frac;
        let mant = sig << 11;
        let exp = raw_exp - 1023;
        (is_neg, exp, mant)
    }
}

#[inline]
fn encode_finite_num(out: &mut Vec<u8>, is_neg: bool, exp: i32, mant: u64) {
    let biased = (exp + EXP_BIAS) as u16;
    out.push(TAG_NUM);
    if is_neg {
        out.push(NUM_NEG_FINITE);
        out.extend_from_slice(&(!biased).to_be_bytes());
        out.extend_from_slice(&(!mant).to_be_bytes());
    } else {
        out.push(NUM_POS_FINITE);
        out.extend_from_slice(&biased.to_be_bytes());
        out.extend_from_slice(&mant.to_be_bytes());
    }
}

#[inline]
fn encode_escaped_bytes(out: &mut Vec<u8>, tag: u8, bytes: &[u8]) {
    out.push(tag);
    for &b in bytes {
        if b == 0x00 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0x00);
    out.push(0x01);
}

/// Appends the ascending binary-collated memcomparable encoding of `values`
/// into `out`, matching `morzedb-turso-lsm::memcmp` byte-for-byte.
pub fn encode_partition_key_into(
    out: &mut Vec<u8>,
    values: &[SqlValue],
) -> Result<(), MorzeDbError> {
    for val in values {
        match val {
            SqlValue::Null => out.push(TAG_NULL),
            SqlValue::Int(0) => {
                out.push(TAG_NUM);
                out.push(NUM_ZERO);
            }
            SqlValue::Int(v) => {
                let (is_neg, exp, mant) = decompose_i64(*v);
                encode_finite_num(out, is_neg, exp, mant);
            }
            SqlValue::Real(v) if v.is_nan() => out.push(TAG_NULL),
            SqlValue::Real(v) if *v == 0.0 => {
                out.push(TAG_NUM);
                out.push(NUM_ZERO);
            }
            SqlValue::Real(v) if v.is_infinite() => {
                out.push(TAG_NUM);
                out.push(if v.is_sign_negative() {
                    NUM_NEG_INF
                } else {
                    NUM_POS_INF
                });
            }
            SqlValue::Real(v) => {
                let (is_neg, exp, mant) = decompose_f64(*v);
                encode_finite_num(out, is_neg, exp, mant);
            }
            SqlValue::Text(s) => encode_escaped_bytes(out, TAG_TEXT, s.as_bytes()),
            SqlValue::Blob(b) => encode_escaped_bytes(out, TAG_BLOB, b),
        }
    }
    Ok(())
}

/// Encodes typed SQL partition-key column values into a new ascending
/// memcomparable byte buffer matching `morzedb-turso-lsm::memcmp`.
pub fn encode_partition_key(values: &[SqlValue]) -> Result<Vec<u8>, MorzeDbError> {
    let mut out = Vec::with_capacity(values.len() * 10);
    encode_partition_key_into(&mut out, values)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_partition_key_exact_byte_constants() {
        assert_eq!(encode_partition_key(&[]).unwrap(), Vec::<u8>::new());
        assert_eq!(encode_partition_key(&[SqlValue::Null]).unwrap(), vec![0x00]);
        assert_eq!(
            encode_partition_key(&[SqlValue::Int(0)]).unwrap(),
            vec![0x01, 0x02]
        );
        assert_eq!(
            encode_partition_key(&[SqlValue::Real(0.0)]).unwrap(),
            vec![0x01, 0x02]
        );
        assert_eq!(
            encode_partition_key(&[SqlValue::Real(-0.0)]).unwrap(),
            vec![0x01, 0x02]
        );
        assert_eq!(
            encode_partition_key(&[SqlValue::Real(f64::NAN)]).unwrap(),
            vec![0x00]
        );
        assert_eq!(
            encode_partition_key(&[SqlValue::Real(f64::NEG_INFINITY)]).unwrap(),
            vec![0x01, 0x00]
        );
        assert_eq!(
            encode_partition_key(&[SqlValue::Real(f64::INFINITY)]).unwrap(),
            vec![0x01, 0x04]
        );
        // 1 = 1.0 * 2^0 => biased exp = 2048 = 0x0800, mant = 1 << 63 = 0x8000_0000_0000_0000
        let one_bytes = vec![
            0x01, 0x03, 0x08, 0x00, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        assert_eq!(
            encode_partition_key(&[SqlValue::Int(1)]).unwrap(),
            one_bytes
        );
        assert_eq!(
            encode_partition_key(&[SqlValue::Real(1.0)]).unwrap(),
            one_bytes
        );
        // -1 => inverted biased exp & mant
        let neg_one_bytes = vec![
            0x01, 0x01, 0xF7, 0xFF, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        ];
        assert_eq!(
            encode_partition_key(&[SqlValue::Int(-1)]).unwrap(),
            neg_one_bytes
        );
        assert_eq!(
            encode_partition_key(&[SqlValue::Real(-1.0)]).unwrap(),
            neg_one_bytes
        );
        // Text with embedded NUL
        assert_eq!(
            encode_partition_key(&[SqlValue::Text("a\0b".to_string())]).unwrap(),
            vec![0x02, b'a', 0x00, 0xFF, b'b', 0x00, 0x01]
        );
        // Blob with 0x00 and 0xFF
        assert_eq!(
            encode_partition_key(&[SqlValue::Blob(vec![0x00, 0xFF, 0x01])]).unwrap(),
            vec![0x03, 0x00, 0xFF, 0xFF, 0x01, 0x00, 0x01]
        );
    }

    #[test]
    fn encode_partition_key_ordering_invariants() {
        let ints = [i64::MIN, i64::MIN + 1, -1_000, -1, 0, 1, 1_000, i64::MAX - 1, i64::MAX];
        for pair in ints.windows(2) {
            let a = encode_partition_key(&[SqlValue::Int(pair[0])]).unwrap();
            let b = encode_partition_key(&[SqlValue::Int(pair[1])]).unwrap();
            assert!(a < b, "expected {} < {}", pair[0], pair[1]);
        }

        let floats = [
            f64::NEG_INFINITY,
            -1e100,
            -1.0,
            -f64::MIN_POSITIVE,
            -f64::from_bits(1),
            0.0,
            f64::from_bits(1),
            f64::MIN_POSITIVE,
            1.0,
            1e100,
            f64::INFINITY,
        ];
        for pair in floats.windows(2) {
            let a = encode_partition_key(&[SqlValue::Real(pair[0])]).unwrap();
            let b = encode_partition_key(&[SqlValue::Real(pair[1])]).unwrap();
            assert!(a < b, "expected {} < {}", pair[0], pair[1]);
        }
        assert_eq!(
            encode_partition_key(&[SqlValue::Real(-0.0)]).unwrap(),
            encode_partition_key(&[SqlValue::Real(0.0)]).unwrap()
        );

        // Cross-storage-class order: NULL < NUM < TEXT < BLOB
        let k_null = encode_partition_key(&[SqlValue::Null]).unwrap();
        let k_num = encode_partition_key(&[SqlValue::Int(i64::MAX)]).unwrap();
        let k_text = encode_partition_key(&[SqlValue::Text(String::new())]).unwrap();
        let k_blob = encode_partition_key(&[SqlValue::Blob(Vec::new())]).unwrap();
        assert!(k_null < k_num);
        assert!(k_num < k_text);
        assert!(k_text < k_blob);

        // Text with embedded NULs preserves lexicographic order
        let texts = ["", "\0", "\0\0", "\0a", "a", "a\0", "a\0b", "aa", "b"];
        for pair in texts.windows(2) {
            let a = encode_partition_key(&[SqlValue::Text(pair[0].to_string())]).unwrap();
            let b = encode_partition_key(&[SqlValue::Text(pair[1].to_string())]).unwrap();
            assert!(a < b, "expected {:?} < {:?}", pair[0], pair[1]);
        }

        // Composite multi-column key ordering
        let c1 = encode_partition_key(&[SqlValue::Int(1), SqlValue::Text("a".to_string())]).unwrap();
        let c2 = encode_partition_key(&[SqlValue::Int(1), SqlValue::Text("b".to_string())]).unwrap();
        let c3 = encode_partition_key(&[SqlValue::Int(2), SqlValue::Text("a".to_string())]).unwrap();
        assert!(c1 < c2);
        assert!(c2 < c3);
    }

    #[test]
    fn from_sql_f32_rejects_finite_overflow() {
        assert_eq!(f32::from_sql("c", &SqlValue::Real(1.5)).unwrap(), 1.5_f32);
        assert_eq!(
            f32::from_sql("c", &SqlValue::Real(f64::INFINITY)).unwrap(),
            f32::INFINITY
        );
        assert_eq!(
            f32::from_sql("c", &SqlValue::Real(f64::NEG_INFINITY)).unwrap(),
            f32::NEG_INFINITY
        );
        assert!(f32::from_sql("c", &SqlValue::Real(f64::NAN))
            .unwrap()
            .is_nan());
        for overflow in [f64::MAX, f64::MIN, 1e300, -1e300] {
            assert!(
                f32::from_sql("c", &SqlValue::Real(overflow)).is_err(),
                "expected error for {overflow}"
            );
        }
    }
}
